"""Everything that is said of an alert is said by the definition that judged it.

An alert has one: the one in force where it opened, for whatever replaces a definition closes
the alert. A reader finds it by the LSN of its fact, and not by the check's identity. An
identity is a name and 16 hex digits of a hash, and two definitions may have the same: `UP_03`
and `UP_06` are such a pair (tests/reported_kinds.py). Neither can take the other's place, but
after a removal, or another version between them, both are in one audit. Looked up by identity,
the alert of one is told by the threshold of the other.
"""

from collections.abc import Callable, Iterator
from contextlib import closing
from pathlib import Path

import pytest

from tests.board_tools import tree
from tests.check_facts import HOT_60, HOT_60_IDENTITY, HOT_65, HOT_65_IDENTITY, UP, UP_IDENTITY
from tests.readers import page_of, query_of
from tests.reported_kinds import OF_ONE_IDENTITY, ONE_IDENTITY
from tests.told_of_a_check import History, Told, explained, threshold_of

UP_03, UP_06 = OF_ONE_IDENTITY


@pytest.fixture
def history(tmp_path: Path) -> Iterator[History]:
    with closing(History(tmp_path / "data")) as opened:
        yield opened


# --- a definition under an alert --------------------------------------------------------


def test_a_redefinition_under_a_firing_alert_reads_as_two_episodes(history: History) -> None:
    """66 is above both thresholds. The definition closes the alert, and it is the next sample
    that opens another: no definition opens one."""
    first = history.define(HOT_60)
    one = history.sample(66.0, "temp")
    second = history.define(HOT_65)
    two = history.sample(66.0, "temp")
    with query_of(history.data) as live:
        told = Told(live, history.data, "hot")
        before, after = told.alerts()
        assert (before["opened"]["lsn"], before["opened"]["cause"]) == (one, "sample")
        assert before["closed"]["lsn"] == second
        assert before["closed"]["cause"] == "defined check"
        assert (after["opened"]["lsn"], after["opened"]["cause"]) == (two, "sample")
        assert after["closed"] is None
        assert (before["identity"], after["identity"]) == (HOT_60_IDENTITY, HOT_65_IDENTITY)
        told.is_judged_by(before, first, HOT_60)
        told.is_judged_by(after, second, HOT_65)
        assert told.board() == {two: 65.0}
        assert told.definitions() == [
            (HOT_60_IDENTITY, first, HOT_60),
            (HOT_65_IDENTITY, second, HOT_65),
        ]
        for alert in (before, after):
            moves = [row for row in alert["facts"] if row["kind"] == "transition"]
            assert [(row["to"], row["cause"]) for row in moves] == [("firing", "sample")]
    listing = explained(history.data, "hot").splitlines()
    assert not [line for line in listing if "by defined check," in line]
    assert len([line for line in listing if line.endswith("by defined check")]) == 1


def test_the_card_of_an_alert_that_a_definition_closed_leads_to_that_fact_on_its_page(
    history: History,
) -> None:
    history.define(HOT_60)
    history.sample(66.0, "temp")
    closed = history.define(HOT_65)
    with query_of(history.data) as live:
        [alert] = Told(live, history.data, "hot").alerts()
        where = f"/alerts/hot/{alert['group_key']}/{alert['opened']['lsn']}"
        page = tree(page_of(live, where))
    links = [link for said in page.having("class", "evidence") for link in said.tagged("a")]
    to = {link.attrs["href"] for link in links if link.text() == f"LSN {closed}"}
    assert to
    for href in to:
        address, _, fact = href.partition("#")
        assert address == where
        assert page.having("id", fact)


# --- two definitions of one identity ----------------------------------------------------


def _by_a_removal(history: History) -> list[tuple[int, bytes]]:
    history.remove()
    return []


def _by_another_version(history: History) -> list[tuple[int, bytes]]:
    return [(history.define(UP), UP)]


BETWEEN: dict[str, Callable[[History], list[tuple[int, bytes]]]] = {
    "a removal": _by_a_removal,
    "a third version": _by_another_version,
}


@pytest.mark.parametrize("forgotten", [False, True], ids=["in the log", "past retention"])
@pytest.mark.parametrize("between", BETWEEN)
@pytest.mark.parametrize("pair", [(UP_03, UP_06), (UP_06, UP_03)], ids=["0.3 first", "0.6 first"])
def test_an_alert_is_told_by_its_own_definition_and_not_by_another_of_its_identity(
    history: History,
    pair: tuple[bytes, bytes],
    between: str,
    *,
    forgotten: bool,
) -> None:
    """One value for both would be told by either. The first alert is over 0.3 and 0.6 alike when
    0.6 comes first."""
    values = {UP_03: 0.4, UP_06: 0.7}
    first = history.define(pair[0])
    one = history.sample(values[pair[0]])
    with query_of(history.data) as live:
        # A reader that follows: it has asked for the first definition before the second is.
        told = Told(live, history.data, "up")
        told.is_judged_by(told.alerts()[0], first, pair[0])
        assert told.board() == {one: threshold_of(pair[0])}

        others = BETWEEN[between](history)
        second = history.define(pair[1])
        two = history.sample(values[pair[1]])
        if forgotten:
            history.forget()
            assert history.log_begins() > two
        with query_of(history.data) as fresh:
            for reader in (live, fresh):
                told = Told(reader, history.data, "up")
                before, after = told.alerts()
                assert before["identity"] == after["identity"] == ONE_IDENTITY
                assert (before["opened"]["lsn"], after["opened"]["lsn"]) == (one, two)
                told.is_judged_by(before, first, pair[0], drawn=not forgotten)
                told.is_judged_by(after, second, pair[1], drawn=not forgotten)
                assert told.board() == {two: threshold_of(pair[1])}

                # And the check: both, each with its own LSN, and the rule of the one that runs.
                assert told.answer["live_identity"] == ONE_IDENTITY
                assert told.definitions() == [
                    (ONE_IDENTITY, first, pair[0]),
                    *((UP_IDENTITY, lsn, definition) for lsn, definition in others),
                    (ONE_IDENTITY, second, pair[1]),
                ]
                assert told.rule() == threshold_of(pair[1])


def test_a_check_watches_by_the_newest_of_two_definitions_and_lists_them_as_they_came(
    history: History,
) -> None:
    """0.3 comes back after 0.6. It keeps its place in the list, with the LSN of its newest fact,
    so the last of the list is not the one that runs."""
    history.define(UP_03)
    history.remove()
    other = history.define(UP_06)
    history.remove()
    back = history.define(UP_03)
    with query_of(history.data) as live:
        told = Told(live, history.data, "up")
        assert [entry["lsn"] for entry in told.answer["definitions"]] == [back, other]
        assert told.rule() == threshold_of(UP_03)


def test_a_check_is_defined_again_by_the_same_bytes_only(history: History) -> None:
    """After a removal, a definition with the identity of one before it and other bytes is new.
    The one with the same bytes comes back."""
    first = history.define(UP_03)
    history.remove()
    other = history.define(UP_06)
    history.remove()
    back = history.define(UP_03)
    history.remove()
    twice = history.define(UP_06)
    with query_of(history.data) as live:
        told = Told(live, history.data, "up")
        assert told.changes() == [
            (first, False, None),
            (other, False, None),
            (back, True, None),
            (twice, True, None),
        ]
        # The LSN of each is the one of its newest fact.
        assert told.definitions() == [(ONE_IDENTITY, back, UP_03), (ONE_IDENTITY, twice, UP_06)]
        assert told.rule() == 0.6
        timeline = told.page().by_id("audit").text()
        assert timeline.count("defined again") == 2


def test_a_change_is_between_the_two_that_are_beside_each_other_in_the_log(
    history: History,
) -> None:
    """The versions 0.3, 0.5, 0.6 and 0.5 of a check, of which two have one identity."""
    lsns = [history.define(definition) for definition in (UP_03, UP, UP_06, UP)]
    with query_of(history.data) as live:
        told = Told(live, history.data, "up")
        assert told.changes() == [
            (lsns[0], False, None),
            (lsns[1], False, ("0.3", "0.5")),
            (lsns[2], False, ("0.5", "0.6")),
            (lsns[3], False, ("0.6", "0.5")),
        ]


def test_a_definition_that_closed_an_alert_says_what_it_changed_of_the_alert_s_own(
    history: History,
) -> None:
    """The alert of 0.6 is closed by 0.5. There was a 0.3 of the same identity before."""
    history.define(UP_03)
    history.remove()
    history.define(UP_06)
    history.sample(0.7)
    closing_lsn = history.define(UP)
    with query_of(history.data) as live:
        told = Told(live, history.data, "up")
        [alert] = told.alerts()
        [row] = [row for row in alert["facts"] if row["kind"] == "check_defined"]
        assert (row["lsn"], alert["closed"]["lsn"]) == (closing_lsn, closing_lsn)
        [threshold] = [one for one in row["change"]["difference"] if one["key"] == "threshold"]
        assert (threshold["before"], threshold["after"]) == (0.6, 0.5)
        text = explained(history.data, "up", "--group", alert["group_key"])
        assert "threshold 0.6 -> 0.5" in text
