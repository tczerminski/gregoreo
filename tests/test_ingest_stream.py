"""The gateway's one stream to `ingest`, against an `ingest` that says what the test wrote.

What `ingest` may say, and what a client makes of it, is gregoreo/facts/docs/port.md:
"ACKNOWLEDGED", "The state of `ingest`", "When the stream ends", "The gateway". Every
answer here is written by hand from it, ids and numbers included. The same stream
against a real `ingest` is tests/test_ingest_stream_served.py's.

One hook: `IngestStream(connect, max_known=...)` says how many series the table of ids
holds, `MAX_KNOWN` by default. Without it a full table takes a million series to reach.
"""

import inspect
from collections.abc import Callable
from typing import override

import pytest

from gregoreo.facts.domain import bundle
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.port import (
    BadFrame,
    Block,
    EndCode,
    LabelledSamples,
    ProblemClosed,
    ProblemOpen,
    Refusal,
    Samples,
    StreamEnded,
)
from gregoreo.gateway.application.ingest_stream import (
    MAX_KNOWN,
    Accepted,
    Blamed,
    IngestStream,
    Known,
    Unknown,
)
from tests.answering_port import AnsweringPort, Said
from tests.gateway_peers import (
    A2,
    FRAMEFUL,
    A,
    Answer,
    B,
    C,
    Clock,
    Connects,
    Pairs,
    Scripted,
    ack,
    at,
    by_id,
    delivery,
    labelled,
    learnt,
    reason,
    refusals,
    says,
    sent,
)
from tests.port_client import socket_directory

NONE_OWED = Owed.Summary(0, 0)
# The answers to a BUNDLE, which the gateway never sends, for two reports settled up to 4.
ACCEPTED = bundle.Accepted(4, (900, 929))
REFUSED = bundle.Refused(4, (bundle.BundleRefusal(1, 15, 1_200, "old"),))


def knowing(*later: Answer) -> Scripted:
    """A connection whose first answer gives A the id 7 and B the id 8, to number 2."""
    return Scripted(says(NONE_OWED, ack(2, (7, 0), (8, 0))), *later)


# --- labels first, ids from then on ------------------------------------------------------


def test_a_series_goes_with_its_labels_until_it_has_an_id() -> None:
    end = Scripted(
        says(NONE_OWED, ack(2, (7, 0), (8, 2))),
        says(ack(4)),
        says(ack(6, (7, 0), (9, 0))),
        says(ack(8)),
    )
    connects = Connects(end)
    stream = IngestStream(connects)
    for time, series in ((1, (A, B)), (2, (B, A)), (3, (A, C)), (4, (C, A))):
        assert stream.settle(at(time, *series)) == Accepted()
    assert sent(end) == [
        labelled(1, A, B),
        # The labels cost their bytes once: nothing of them is in a frame of ids.
        Samples((Block(2, 2, (1.0,), (8,)), Block(2, 0, (1.0,), (7,)))),
        labelled(3, A, C),
        by_id(4, 9, 7),
    ]
    assert connects.made == 1
    assert not end.closed


def test_the_latest_id_told_for_the_labels_holds() -> None:
    # A stands twice in one frame, B between; the series was dropped and defined again.
    end = Scripted(says(NONE_OWED, ack(3, (7, 0), (8, 0), (9, 0))), says(ack(4)))
    stream = IngestStream(Connects(end))
    stream.settle(at(1, A, B, A))
    stream.settle(at(2, A))
    assert sent(end)[1] == by_id(2, 9)


def test_an_id_of_0_is_no_id_and_takes_the_older_one_away() -> None:
    end = knowing(says(ack(4, (0, 0), (0, 0))), says(ack(5, (0, 0))), says(ack(6)))
    stream, _ = learnt(end)
    stream.settle(at(2, A, C))
    stream.settle(at(3, A))
    stream.settle(at(4, B))
    assert sent(end)[1:] == [labelled(2, A, C), labelled(3, A), by_id(4, 8)]


def test_a_full_table_of_ids_is_cleared() -> None:
    end = Scripted(
        says(NONE_OWED, ack(2, (7, 0), (8, 0))),
        says(ack(4)),
        says(ack(5, (9, 0))),
        says(ack(6)),
        says(ack(7, (7, 0))),
        says(ack(9)),
    )
    stream = IngestStream(Connects(end), max_known=2)
    for time, series in enumerate([(A, B), (A, B), (C,), (C,), (A,), (C, A)], 1):
        assert stream.settle(at(time, *series)) == Accepted()
    assert sent(end) == [
        labelled(1, A, B),
        by_id(2, 7, 8),  # two of two: full, and nothing more to hold yet
        labelled(3, C),
        by_id(4, 9),
        labelled(5, A),  # it went when C came
        by_id(6, 9, 7),
    ]


def test_a_series_told_again_does_not_clear_a_full_table() -> None:
    end = Scripted(
        says(NONE_OWED, ack(2, (7, 0), (8, 0))), says(ack(4, (9, 0), (0, 0))), says(ack(6))
    )
    stream = IngestStream(Connects(end), max_known=2)
    for time, series in enumerate([(A, B), (A, C), (A, B)], 1):
        assert stream.settle(at(time, *series)) == Accepted()
    assert sent(end)[2] == by_id(3, 9, 8)


def test_the_table_holds_a_million_series_unless_told_otherwise() -> None:
    assert inspect.signature(IngestStream).parameters["max_known"].default == MAX_KNOWN
    assert MAX_KNOWN == 1_000_000


def test_a_request_of_no_samples_sends_nothing() -> None:
    end = knowing()
    stream, _ = learnt(end)
    assert stream.settle([]) == Accepted()
    assert len(end.sent) == 1


@pytest.mark.parametrize("ends", [(), (ConnectionRefusedError("nobody"),)])
def test_a_request_with_nothing_for_ingest_is_answered_without_a_connect(
    ends: tuple[OSError, ...],
) -> None:
    # Unsettled, a sender would repeat for ever what can never be written.
    connects = Connects(*ends)
    stream = IngestStream(connects)
    assert stream.settle([]) == Accepted()
    [(index, why)] = refusals(stream.settle([(A, 2**63, 1.0)]))
    assert (index, bool(why)) == (0, True)
    assert connects.made == 0


# --- refusals ----------------------------------------------------------------------------


def test_a_refusal_names_the_sample_by_its_index_in_the_request() -> None:
    # Two frames: the places start again at 1 in the second, the indices do not.
    end = knowing(
        says(ack(2 + FRAMEFUL, refused=(Refusal(2, 7, "late"), Refusal(FRAMEFUL, 8, "other")))),
        says(ack(5 + FRAMEFUL, refused=(Refusal(3, 9, "old"),))),
    )
    stream, _ = learnt(end)
    outcome = stream.settle(at(2, *(A,) * FRAMEFUL, B, B, B))
    assert refusals(outcome) == [(1, "late"), (FRAMEFUL - 1, "other"), (FRAMEFUL + 2, "old")]
    assert sent(end)[2] == by_id(2, 8, 8, 8)


def test_a_refusal_without_a_text_is_told_by_the_name_of_its_code() -> None:
    # `ingest` sends no text from the 101st refusal of a frame on.
    refused = (Refusal(1, 7, ""), Refusal(2, 10, ""), Refusal(3, 99, ""))
    stream, _ = learnt(knowing(says(ack(5, refused=refused))))
    first, second, third = refusals(stream.settle(at(2, A, B, A)))
    assert [first, second] == [(0, "OUT_OF_ORDER"), (1, "TOO_FAR_IN_FUTURE")]
    # A code this version has no name for is a refusal all the same.
    assert third[0] == 2
    assert "99" in third[1]


def test_what_the_gateway_refuses_itself_stands_with_what_ingest_refused() -> None:
    end = knowing(says(ack(4, refused=(Refusal(2, 7, "late"),))))
    stream, _ = learnt(end)
    outcome = stream.settle([(A, 2, 1.0), (A, 2**63, 1.0), (B, 2, 1.0)])
    own, late = refusals(outcome)  # in the order they were found
    assert late == (2, "late")
    assert own[0] == 1
    assert own[1]
    assert sent(end)[1] == by_id(2, 7, 8)


# --- a dropped series --------------------------------------------------------------------


@pytest.mark.parametrize(
    "others", [(), (Refusal(2, 7, "late"),)], ids=["alone", "with another refusal"]
)
def test_a_dropped_series_leaves_the_request_unsettled(others: tuple[Refusal, ...]) -> None:
    # A 400 would have the sender drop a sample that is good.
    end = knowing(
        says(ack(4, refused=(Refusal(1, 14, "dropped"), *others))), says(ack(6, (9, 0), (8, 0)))
    )
    stream, connects = learnt(end)
    reason(stream.settle(at(2, A, B)))
    assert stream.settle(at(2, A, B)) == Accepted()
    assert sent(end)[2] == labelled(2, A, B)
    assert (connects.made, end.closed) == (1, False)


def test_a_dropped_id_is_forgotten_under_every_spelling_and_replica() -> None:
    # Two orders of the labels, and two replicas of a cluster, share one id.
    end = Scripted(
        says(NONE_OWED, ack(4, (7, 1), (7, 2), (7, 1), (8, 0))),
        says(ack(5, refused=(Refusal(1, 14, "dropped"),))),
        says(ack(6)),
        says(ack(7, (9, 1))),
        says(ack(8, (9, 2))),
    )
    x, y = (("__replica__", "x"), *A), (("__replica__", "y"), *A)
    x2 = (*A, ("__replica__", "x"))
    stream = IngestStream(Connects(end))
    stream.settle(at(1, x, y, x2, B))
    reason(stream.settle(at(2, x)))
    for time, one in ((3, B), (4, x2), (5, y)):
        assert stream.settle(at(time, one)) == Accepted()
    assert sent(end)[2:] == [by_id(3, 8), labelled(4, x2), labelled(5, y)]


def test_the_reason_after_a_drop_counts_no_series() -> None:
    # One series in two spellings: only `ingest` knows that it is one.
    end = Scripted(
        says(NONE_OWED, ack(2, (7, 0), (7, 0))),
        says(ack(4, refused=(Refusal(1, 14, "dropped"), Refusal(2, 14, "dropped")))),
    )
    stream = IngestStream(Connects(end))
    stream.settle(at(1, A, A2))
    why = reason(stream.settle(at(2, A, A2)))
    assert all(word in why for word in ("ingest", "dropped", "series"))
    assert not any(letter.isdigit() for letter in why)


@pytest.mark.parametrize("before", [(), (B,)], ids=["first frame", "a later one"])
def test_a_drop_told_of_labels_without_an_id_is_unsettled_too(before: tuple[Pairs, ...]) -> None:
    # The page has code 14 for ids alone, but a sample it names is not written.
    end = Scripted(
        *(says(NONE_OWED, ack(1, (8, 0))) for _ in before),
        says(NONE_OWED, ack(len(before) + 1, (0, 0), refused=(Refusal(1, 14, "dropped"),))),
    )
    stream = IngestStream(Connects(end))
    for one in before:
        assert stream.settle(at(1, one)) == Accepted()
    reason(stream.settle(at(2, A)))
    assert not end.closed


def test_one_unsettled_request_is_enough_for_all_its_dropped_series() -> None:
    # One in each frame: the second frame is still sent, and by the ids it was to have.
    end = Scripted(
        says(NONE_OWED, ack(3, (7, 0), (8, 0), (9, 0))),
        says(ack(3 + FRAMEFUL, refused=(Refusal(1, 14, "dropped"),))),
        says(ack(5 + FRAMEFUL, refused=(Refusal(2, 14, "dropped"),))),
        says(ack(6 + FRAMEFUL)),
        says(ack(7 + FRAMEFUL, (10, 0))),
        says(ack(8 + FRAMEFUL, (11, 0))),
    )
    stream = IngestStream(Connects(end))
    stream.settle(at(1, A, B, C))
    reason(stream.settle(at(2, *(A,) * FRAMEFUL, A, B)))
    for time, one in ((3, C), (4, A), (5, B)):
        assert stream.settle(at(time, one)) == Accepted()
    assert sent(end)[2:] == [by_id(2, 7, 8), by_id(3, 9), labelled(4, A), labelled(5, B)]


# --- the stream ends ---------------------------------------------------------------------

BAD = BadFrame(EndCode.BAD_BODY, "a body that does not follow the page")
# What can come in place of the acknowledgement of a frame of ids with reports 3 and 4.
ENDINGS = {
    "an end without a word": says(None),
    "an end after some news": says(Owed.Summary(1, 5), None),
    "code 1": says(StreamEnded(1, "the version is unknown")),
    "a code with no name": says(StreamEnded(99, "not the leader")),
    "no answer in time": says(TimeoutError("10 s")),
    "bytes off the page": says(BAD),
    "UP_TO one short": says(ack(3)),
    "UP_TO one over": says(ack(5)),
    "a series in answer to ids": says(ack(4, (7, 0))),
    "a place of 0": says(ack(4, refused=(Refusal(0, 7, "late"),))),
    "a place past the frame": says(ack(4, refused=(Refusal(3, 7, "late"),))),
    "a place in the frame and one past it": says(
        ack(4, refused=(Refusal(1, 7, "late"), Refusal(3, 7, "late")))
    ),
    # The two sides count different frames, so no acknowledgement after it can be trusted.
    "ACCEPTED before the acknowledgement": says(ACCEPTED, ack(4)),
    "REFUSED before the acknowledgement": says(REFUSED, ack(4)),
    # It fits, but `ingest` cannot have settled a frame it never had whole.
    "a failed send and an acknowledgement": says(ack(4), sent=False),
    # The peer was gone before it had the whole frame: what it said last is read.
    "a failed send and an end": says(None, sent=False),
    "a failed send and code 1": says(StreamEnded(1, "the version is unknown"), sent=False),
    "a failed send and silence": says(TimeoutError("10 s"), sent=False),
    "a failed send and bytes off the page": says(BAD, sent=False),
    # The deadline passed with the frame half sent: nothing is read any more, though
    # something would be there.
    "a send not done in time": says(ack(4), sent=TimeoutError("10 s")),
}


@pytest.mark.parametrize("ending", ENDINGS.values(), ids=ENDINGS)
def test_a_stream_that_ends_first_leaves_the_request_unsettled(ending: Answer) -> None:
    first = Scripted(
        says(delivery(3), Owed.Summary(1, 3), ack(2, (7, 0), (8, 0))),
        ending,
    )
    # Nothing of the old stream is kept: neither the ids, nor the count of reports, nor
    # the problem.
    second = Scripted(says(NONE_OWED, ack(2, (17, 0), (18, 0))), says(ack(4)), says(ack(4)))
    stream, connects = learnt(first, second)
    reason(stream.settle(at(2, A, B)))
    assert (first.closed, len(first.sent)) == (True, 2)
    assert stream.settle(at(2, A, B)) == Accepted()
    assert stream.settle(at(3, A, B)) == Accepted()
    assert sent(second) == [labelled(2, A, B), by_id(3, 17, 18)]
    assert stream.state() == Known((), NONE_OWED, waited=None, overdue=False)
    assert connects.made == 2


@pytest.mark.parametrize(
    ("ending", "told"),
    [
        (says(StreamEnded(1, "the version is unknown")), ("1", "the version is unknown")),
        (says(StreamEnded(99, "not the leader")), ("99", "not the leader")),
        (says(TimeoutError("not in 10 s")), ("not in 10 s",)),
    ],
)
def test_the_reason_holds_what_was_heard(ending: Answer, told: tuple[str, ...]) -> None:
    stream, _ = learnt(knowing(ending))
    why = reason(stream.settle(at(2, A)))
    assert all(part in why for part in told)


@pytest.mark.parametrize("told", [(), (delivery(3),)], ids=["nothing", "a problem"])
def test_a_first_acknowledgement_without_owed_settles_nothing(
    told: tuple[ProblemOpen, ...],
) -> None:
    # The page has OWED before it. "None owed" would be the gateway's invention.
    first, second = (Scripted(says(*told, ack(1, (7, 0)))) for _ in range(2))
    third = Scripted(says(NONE_OWED, ack(1, (17, 0))))
    stream = IngestStream(Connects(first, second, third))
    reason(stream.settle(at(1, A)))
    reason(stream.settle(at(1, A)))
    assert (first.closed, second.closed) == (True, True)
    assert stream.settle(at(1, A)) == Accepted()
    assert sent(third) == [labelled(1, A)]


@pytest.mark.parametrize("named", [(), ((7, 0),), ((7, 0), (8, 0), (9, 0))])
def test_an_acknowledgement_of_other_series_leaves_the_request_unsettled(
    named: tuple[tuple[int, int], ...],
) -> None:
    first = Scripted(says(NONE_OWED, ack(2, *named)))
    second = Scripted(says(NONE_OWED, ack(1, (7, 0))))
    stream = IngestStream(Connects(first, second))
    reason(stream.settle(at(1, A, B)))
    assert first.closed
    stream.settle(at(2, A))
    assert sent(second) == [labelled(2, A)]


def test_labels_that_did_not_go_out_whole_are_not_settled_and_give_no_ids() -> None:
    first = Scripted(says(NONE_OWED, ack(1, (7, 0)), sent=False))
    second = Scripted(says(NONE_OWED, ack(1, (17, 0))))
    stream = IngestStream(Connects(first, second))
    reason(stream.settle(at(1, A)))
    assert first.closed
    assert stream.settle(at(1, A)) == Accepted()
    assert sent(second) == [labelled(1, A)]


def test_the_reports_of_every_frame_of_a_stream_are_counted() -> None:
    # An acknowledgement that would fit a stream with this frame alone does not fit.
    first = knowing(says(ack(4)), says(ack(4)), says(ack(2)))
    stream, _ = learnt(first)
    assert stream.settle(at(2, A, B)) == Accepted()
    stream.state()  # no reports, no numbers
    reason(stream.settle(at(3, A, B)))
    assert first.closed


@pytest.mark.parametrize("refused", [(Refusal(1, 7, "late"),), (Refusal(1, 14, "dropped"),)])
def test_an_end_outweighs_the_refusals_already_known(refused: tuple[Refusal, ...]) -> None:
    # The second frame's samples may be good, so the sender has to repeat them.
    end = knowing(says(ack(2 + FRAMEFUL, refused=refused)), says(None))
    stream, _ = learnt(end)
    reason(stream.settle(at(2, *(A,) * FRAMEFUL, B)))
    assert end.closed


def test_after_an_end_the_rest_of_the_request_is_not_sent() -> None:
    # The gateway repeats nothing: its sender does, with every sample.
    end = knowing(says(None))
    stream, connects = learnt(end)
    reason(stream.settle(at(2, *(A,) * FRAMEFUL, B)))
    assert (len(end.sent), connects.made) == (2, 1)


# --- a frame that is to blame ------------------------------------------------------------


@pytest.mark.parametrize("code", [2, 3, 4])
@pytest.mark.parametrize("whole", [True, False], ids=["sent", "a failed send"])
def test_a_blamed_frame_is_never_sent_again(code: int, whole: bool) -> None:  # noqa: FBT001 (pytest names it)
    # News may stand before the last word, also after a send that failed.
    first = knowing(says(Owed.Summary(1, 3), StreamEnded(code, "why it was"), sent=whole))
    second = Scripted(says(NONE_OWED, ack(1, (17, 0))))
    stream, _ = learnt(first, second)
    # Two frames: the second is not sent.
    outcome = stream.settle(at(2, *(A,) * FRAMEFUL, B))
    assert isinstance(outcome, Blamed)
    assert "why it was" in outcome.text
    assert (len(first.sent), first.closed) == (2, True)
    # The shared stream is over, and the next request pays nothing for it.
    assert stream.settle(at(3, A)) == Accepted()
    assert sent(second) == [labelled(3, A)]


@pytest.mark.parametrize("refused", [(Refusal(1, 7, "late"),), (Refusal(1, 14, "dropped"),)])
def test_blame_outweighs_the_refusals_already_known(refused: tuple[Refusal, ...]) -> None:
    # "The one exception", the page says: unsettled, its sender would repeat it for ever.
    end = knowing(says(ack(2 + FRAMEFUL, refused=refused)), says(StreamEnded(4, "why it was")))
    stream, _ = learnt(end)
    assert isinstance(stream.settle(at(2, *(A,) * FRAMEFUL, B)), Blamed)


# --- no `ingest`, or another one ---------------------------------------------------------


@pytest.mark.parametrize("error", [ConnectionRefusedError("nobody"), TimeoutError("10 s")])
def test_without_ingest_nothing_settles_and_each_request_tries_again(error: OSError) -> None:
    end = Scripted(says(NONE_OWED, ack(1, (7, 0))))
    connects = Connects(error, error, end)
    stream = IngestStream(connects)  # it starts without `ingest`
    reason(stream.settle(at(1, A)))
    unknown = stream.state()
    assert isinstance(unknown, Unknown)
    assert unknown.reason
    assert stream.settle(at(1, A)) == Accepted()
    assert connects.made == 3


def test_a_stream_that_ended_between_requests_costs_nobody_anything() -> None:
    first = knowing()
    second = Scripted(says(NONE_OWED, ack(2, (17, 0), (18, 0))))
    third = Scripted(says(delivery(3), NONE_OWED, ack(0)))
    stream, connects = learnt(first, second, third)
    first.gone = True
    assert stream.settle(at(2, A, B)) == Accepted()
    assert sent(second) == [labelled(2, A, B)]
    second.gone = True
    assert stream.state() == Known((delivery(3),), NONE_OWED, waited=None, overdue=False)
    assert (first.closed, second.closed, third.closed) == (True, True, False)
    assert (len(first.sent), connects.made) == (1, 3)


def test_a_dead_stream_and_no_new_one_leaves_the_request_unsettled() -> None:
    first = knowing()
    second = Scripted(says(NONE_OWED, ack(1, (17, 0))))
    stream, _ = learnt(first, ConnectionRefusedError("nobody"), second)
    first.gone = True
    reason(stream.settle(at(2, A)))
    assert first.closed
    # The old ids went with the old stream, though no other took its place.
    assert stream.settle(at(2, A)) == Accepted()
    assert sent(second) == [labelled(2, A)]


# --- an exception in the middle ----------------------------------------------------------


@pytest.mark.parametrize("error", [KeyboardInterrupt(), RuntimeError("a bug")])
@pytest.mark.parametrize("where", ["send", "receive"])
@pytest.mark.parametrize("asked", ["settle", "state"])
def test_an_exception_before_the_acknowledgement_closes_the_stream(
    error: BaseException, where: str, asked: str
) -> None:
    # Left open, the acknowledgement of this frame would be read for the next one's.
    late = ack(4) if asked == "settle" else ack(2)
    first = knowing(says(late, sent=error) if where == "send" else says(error, late))
    second = Scripted(says(NONE_OWED, ack(2, (17, 0), (18, 0))))
    stream, _ = learnt(first, second)
    ask: Callable[[], object] = stream.state
    if asked == "settle":
        ask = lambda: stream.settle(at(2, A, B))  # noqa: E731 (one of two, not a function of its own)
    with pytest.raises(type(error)):
        ask()
    assert first.closed
    assert stream.settle(at(2, A, B)) == Accepted()
    assert sent(second) == [labelled(2, A, B)]


# --- the state of `ingest` ---------------------------------------------------------------


def test_the_state_is_what_ingest_told_up_to_its_last_acknowledgement() -> None:
    unknown = delivery(9, kind="unknown")
    end = Scripted(
        says(delivery(3), delivery(5), Owed.Summary(2, 3), ack(0)),
        says(delivery(3, "still down", alerts=1), ack(0)),  # the same FACT: it replaces
        says(unknown, ProblemClosed(3), ProblemClosed(5), Owed.Summary(4, 6), ack(0)),
        # The first FACT names no problem that was told: nothing to close.
        says(ProblemClosed(77), ProblemClosed(9), NONE_OWED, ack(0)),
        says(ack(0)),
    )
    stream = IngestStream(Connects(end), clock=Clock())
    assert stream.state() == Known(
        (delivery(3), delivery(5)), Owed.Summary(2, 3), waited=0.0, overdue=False
    )
    assert stream.state() == Known(
        (delivery(3, "still down", alerts=1), delivery(5)),
        Owed.Summary(2, 3),
        waited=0.0,
        overdue=False,
    )
    # A kind this version does not know is an open problem all the same.
    assert stream.state() == Known((unknown,), Owed.Summary(4, 6), waited=0.0, overdue=False)
    assert stream.state() == Known((), NONE_OWED, waited=None, overdue=False)
    assert stream.state() == Known((), NONE_OWED, waited=None, overdue=False)
    # Each question is a frame of no reports, so each answer is current.
    assert [frame in (Samples(()), LabelledSamples(())) for frame in sent(end)] == [True] * 5


def test_a_kind_the_gateway_does_not_know_is_skipped() -> None:
    # Unlike an answer to a BUNDLE, which it knows and never asked for. The bytes are read by
    # the connection, so it is the real one here.
    later = bytes.fromhex("03 00 00 00 8c 00 00 00 01 02 03 00 00 00 00 00")  # kind 140
    answers = Said(NONE_OWED, later, ack(1, (7, 0))), Said(later, ack(2))
    with socket_directory() as directory, AnsweringPort(directory / "port", *answers) as port:
        stream = IngestStream(port.dial)
        assert stream.settle(at(1, A)) == Accepted()
        assert stream.settle(at(2, A)) == Accepted()
        assert port.connections == 1
        stream.close()


def test_what_was_told_with_a_request_is_known_and_ids_outlive_a_question() -> None:
    end = Scripted(
        says(delivery(3), Owed.Summary(1, 3), ack(1, (7, 0))),
        says(ack(1)),
        says(ack(2)),
    )
    stream = IngestStream(Connects(end), clock=Clock())
    stream.settle(at(1, A))
    assert stream.state() == Known((delivery(3),), Owed.Summary(1, 3), waited=0.0, overdue=False)
    stream.settle(at(2, A))
    assert sent(end)[2] == by_id(2, 7)


def test_the_state_says_whether_what_is_owed_is_overdue() -> None:
    three = Owed.Summary(3, 9)
    end = Scripted(says(three, ack(0)), *[says(ack(0))] * 2, says(Owed.Summary(2, 12), ack(0)))
    clock = Clock()
    stream = IngestStream(Connects(end), clock=clock)
    assert stream.state() == Known((), three, waited=0.0, overdue=False)
    clock.now = 59.999
    assert stream.state() == Known((), three, waited=59.999, overdue=False)
    clock.now = 60.0
    assert stream.state() == Known((), three, waited=60.0, overdue=True)
    clock.now = 61.0
    assert stream.state() == Known((), Owed.Summary(2, 12), waited=0.0, overdue=False)


@pytest.mark.parametrize(
    "ending",
    [
        says(delivery(3), None),
        says(StreamEnded(1, "the version is unknown")),
        says(StreamEnded(2, "unknown kind")),  # a frame of no reports is nobody's request
        says(TimeoutError("10 s")),
        says(BAD),
        says(NONE_OWED, ack(1)),
        says(NONE_OWED, bundle.Accepted(0, ()), ack(0)),  # nobody sent a BUNDLE
        says(NONE_OWED, REFUSED, ack(0)),
        says(ack(0)),  # no OWED, so the state is not whole
        says(delivery(3), ack(0)),
        says(None, sent=False),
        says(NONE_OWED, ack(0), sent=False),
        says(ack(0), sent=TimeoutError("10 s")),
    ],
)
def test_the_state_is_unknown_when_the_stream_ends_before_the_answer(ending: Answer) -> None:
    first, second = Scripted(ending), Scripted(says(NONE_OWED, ack(0)))
    stream = IngestStream(Connects(first, second))
    unknown = stream.state()
    assert isinstance(unknown, Unknown)
    assert unknown.reason
    assert first.closed
    assert stream.state() == Known((), NONE_OWED, waited=None, overdue=False)


# --- the end of the gateway --------------------------------------------------------------


def test_close_closes_the_connection_and_nothing_twice() -> None:
    IngestStream(Connects()).close()  # with no stream there is nothing to close
    end = knowing()
    stream, _ = learnt(end)
    stream.close()
    assert end.closed
    stream.close()


def test_a_connection_whose_close_fails_is_let_go() -> None:
    class Failing(Scripted):
        @override
        def close(self) -> None:
            super().close()
            raise OSError("no close")

    second = Scripted(says(NONE_OWED, ack(1, (17, 0))))
    stream, _ = learnt(Failing(says(NONE_OWED, ack(2, (7, 0), (8, 0)))), second)
    with pytest.raises(OSError, match="no close"):
        stream.close()
    assert stream.settle(at(2, A)) == Accepted()
    assert sent(second) == [labelled(2, A)]
