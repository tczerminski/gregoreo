"""The second look: one machine for both followers (audit.log's and the series
log's), deciding what a poll's failure means.

A poll ends clean, unreadable (an OSError: the environment), damaged (a
WALCorrupted: the bytes) or changed (another file than the one followed).
Damage is believed on the second look only, at the same place with the same
verdict (a restart's cut and re-append can show "damage" once); an OSError is
never believed (too many open files, a permission during a deploy, a network
file system's EIO say nothing about the bytes, however long they last); a
change is believed at once. Stopped is final: the followers never judge
again, and a judge from there is refused.

Held edge by edge (`TRANSITIONS`, every edge through `judge`), then against
a reference over drawn runs of outcomes, then through both followers.
"""

from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st

from gregoreo.facts.infrastructure.second_look import (
    TRANSITIONS,
    IllegalLook,
    Look,
    Outcome,
    SecondLook,
    judge,
)
from tests.stores import tenant_log

F, D, S = Look.FOLLOWING, Look.DOUBTING, Look.STOPPED
CLEAN, IO, DAMAGE, CHANGED = Outcome.CLEAN, Outcome.UNREADABLE, Outcome.DAMAGED, Outcome.CHANGED

EDGES = {
    # (state, outcome, at the doubt's place with its verdict) -> state
    (F, CLEAN, False): F,
    (F, IO, False): D,
    (F, DAMAGE, False): D,
    (F, CHANGED, False): S,
    (D, CLEAN, False): F,
    (D, IO, False): D,
    (D, IO, True): D,  # an OSError is never believed
    (D, DAMAGE, False): D,  # damage elsewhere, or another verdict: a new doubt
    (D, DAMAGE, True): S,  # the same damage at the same place: believed
    (D, CHANGED, False): S,
}
"""The machine's every edge. No edge leaves STOPPED."""


def test_the_table_is_the_machines_every_edge() -> None:
    assert dict(TRANSITIONS) == EDGES
    assert set(Look) == {F, D, S}
    assert set(Outcome) == {CLEAN, IO, DAMAGE, CHANGED}


def _state(look: Look) -> SecondLook:
    if look is D:
        return SecondLook(D, "here", "the verdict")
    return SecondLook(look)


@pytest.mark.parametrize(("edge", "to"), list(EDGES.items()), ids=str)
def test_each_edge_through_judge(edge: tuple[Look, Outcome, bool], to: Look) -> None:
    look, outcome, repeated = edge
    where: str | None
    verdict: str | None
    where, verdict = ("here", "the verdict") if repeated else ("there", "another verdict")
    if outcome is CLEAN:
        where, verdict = None, None
    after = judge(_state(look), outcome, where, verdict)
    assert after.look is to, (edge, after)
    if to is F:
        assert (after.where, after.verdict) == (None, None)
    elif to is D:
        assert (after.where, after.verdict) == (where, verdict)  # the doubt is this poll's
    else:
        assert after.where is None
        assert after.verdict == verdict


def test_the_same_verdict_at_another_place_is_a_new_doubt() -> None:
    """The place counts, not the text alone: a poll that moved on and failed
    with the same words met a new failure."""
    doubted = SecondLook(D, "here", "the verdict")
    after = judge(doubted, DAMAGE, "there", "the verdict")
    assert (after.look, after.where) == (D, "there")
    after = judge(doubted, DAMAGE, "here", "another verdict")
    assert (after.look, after.verdict) == (D, "another verdict")


@pytest.mark.parametrize("outcome", list(Outcome))
def test_a_stopped_follower_is_never_judged_again(outcome: Outcome) -> None:
    stopped = SecondLook(S, None, "damage")
    with pytest.raises(IllegalLook):
        judge(stopped, outcome, "here", "damage")


def _reference(
    runs: list[tuple[Outcome, str | None, str | None]],
) -> tuple[Look, object, str | None]:
    """The rule in words, for a run of (outcome, place, verdict)."""
    look = F
    where: str | None = None
    verdict: str | None = None
    for outcome, place, said in runs:
        if look is S:
            break
        if outcome is CLEAN:
            look, where, verdict = F, None, None
        elif outcome is CHANGED or (
            outcome is DAMAGE and look is D and (where, verdict) == (place, said)
        ):
            look, where, verdict = S, None, said
        else:
            look, where, verdict = D, place, said
    return look, where, verdict


@given(
    st.lists(
        st.tuples(st.sampled_from(list(Outcome)), st.sampled_from("ab"), st.sampled_from("xy")),
        max_size=12,
    )
)
def test_judge_agrees_with_the_rule_over_any_run(runs: list[tuple[Outcome, str, str]]) -> None:
    state = SecondLook(F)
    for outcome, a_place, a_verdict in runs:
        place: str | None = a_place
        said: str | None = a_verdict
        if state.look is S:
            break
        if outcome is CLEAN:
            place, said = None, None
        state = judge(state, outcome, place, said)
    clean: list[tuple[Outcome, str | None, str | None]] = [
        (o, None, None) if o is CLEAN else (o, p, v) for o, p, v in runs
    ]
    assert (state.look, state.where, state.verdict) == _reference(clean)


def test_a_judgement_is_a_new_state() -> None:
    """Immutable: a follower swaps its state, never edits it."""
    state = SecondLook(F)
    after = judge(state, IO, "here", "EIO")
    assert state == SecondLook(F)
    assert after is not state
    with pytest.raises(AttributeError):
        after.look = F  # type: ignore[misc]  # frozen: refused at run time too


# Both followers are this machine: their state is a SecondLook, judged once per poll.


def test_the_audit_follower_is_the_machine(tmp_path: Path) -> None:
    from gregoreo.facts.infrastructure.audit_follower import AuditFollower
    from gregoreo.facts.infrastructure.disk_medium import DiskMedium
    from tests.test_audit_follower import EMFILE, NoOpen, facts, writer

    medium, audit = writer(tmp_path)
    ops = NoOpen(EMFILE)
    follower = AuditFollower(DiskMedium(tmp_path, read_only=True, ops=ops))
    assert follower.look == SecondLook(F)
    audit.append(facts(1))
    ops.fail = 2
    for _ in range(2):
        follower.poll()
        assert follower.look.look is D
        assert follower.look.verdict == follower.doubt == str(EMFILE)
    follower.poll()
    assert follower.look == SecondLook(F)
    assert follower.doubt is None
    medium.close()


def test_the_series_follower_is_the_machine(tmp_path: Path) -> None:
    from tests.test_chart_reads import fill, ingest
    from tests.test_retention import Clock
    from tests.test_series_cache import follower_on
    from tests.test_series_cache_follower import EIO, NoOpen, file_ends

    data = tmp_path / "data"
    clock = Clock()
    with ingest(data, clock, retention=False, segment_size=1 << 20) as store:
        fill(store, clock, range(0, 30, 10))
        ops = NoOpen()
        medium, follower = follower_on(data, ops)
        with medium:
            list(follower.poll())
            assert follower.look == SecondLook(F)
            # Fails from where the log ends now: the new record is past it.
            ops.at = file_ends(data, tenant_log(store).segments()[-1].name)
            fill(store, clock, [30], hosts="a")
            for _ in range(2):
                list(follower.poll())
                assert follower.look.look is D
                assert follower.look.verdict == follower.doubt == EIO
            ops.at = {}
            list(follower.poll())
            assert follower.look == SecondLook(F)
            assert follower.doubt is None
