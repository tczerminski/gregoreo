"""LiveShard's stream: deltas named by position, exact resumes, resets, the
followers' coalescing and keepalives, and the bounds on what is kept and on
what a resume renders. Over audits an AuditLog writes in `tmp_path`, ticked
by hand.
"""

import json
import threading
from pathlib import Path
from threading import Thread
from typing import Any

import pytest

from gregoreo.facts.domain.audit import AuditEntry, PhaseEntry
from gregoreo.facts.domain.checks import Check, Samples, SeriesPhase
from gregoreo.query.application.facts import fact
from gregoreo.query.application.live_shard import (
    UNKNOWN,
    Event,
    LiveShard,
    delta_text,
    event_id,
    parse_event_id,
    reset_text,
)
from gregoreo.query.domain.episodes import Position
from tests.explain_store import TEMP, WALL, A, Receipts
from tests.stores import audit_writes, open_disk_store
from tests.test_live_shard import audit_writer, fresh, live_of, lsns_of, restored, wait_until

# The live stream: deltas, resume, reset.


def test_an_event_id_is_the_position_and_parses_back() -> None:
    assert event_id((120, 3)) == "120-3"
    assert parse_event_id("120-3") == (120, 3)
    assert event_id((-1, -1)) == ""  # nothing folded: no position
    for text in ["", "120", "-1--1", "01-2", "1-02", "1-2-3", " 1-2", "1-2 ", "a-b", "1_0-2"]:
        assert parse_event_id(text) is None, text
    assert parse_event_id("9" * 19 + "-0") == (int("9" * 19), 0)
    assert parse_event_id("9" * 20 + "-0") is None  # past any offset a file can have
    assert parse_event_id("１-2") is None  # digits are ASCII digits


def test_a_new_write_is_one_delta_named_by_its_last_entrys_position(tmp_path: Path) -> None:
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data) as live:
        audit.append(restored(1))
        live.tick()
        start = live.position
        assert live.changes_after(start) is None  # nothing new
        audit.append(restored(2, 3))
        live.tick()
        event = _changed(live, start)
        assert event == Event("delta", live.position, event.data)
        assert event.id == event_id(live.position)
        assert lsns_of(event.data.split("\n")) == [2, 3]


def test_a_delta_is_the_folded_entries_as_fact_rows_one_per_line(tmp_path: Path) -> None:
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data) as live:
        live.tick()  # caught up on the empty audit: what follows is live
        audit.append(restored(1, 2))
        live.tick()
        event = _changed(live, (-1, -1))
        offset = live.position[0]
    rows = [
        fact(entry, Position(offset, index))
        for index, entry in enumerate(fresh(data).view.timeline(None, 10)[::-1])
    ]
    assert event.data.split("\n") == [
        json.dumps(row, ensure_ascii=False, allow_nan=False, separators=(",", ":")) for row in rows
    ]


def test_a_write_of_a_lifecycle_edge_alone_is_a_delta_of_no_rows(tmp_path: Path) -> None:
    """slow fires after three samples over its threshold, so its first such
    sample moves the series from OK to PENDING and does nothing else: that
    sample's audit write holds one entry, the lifecycle edge (PhaseEntry).
    Lifecycle edges are not fact rows. The default delta, after that write,
    renders without raising and holds no row."""
    data = tmp_path / "data"

    def slow() -> Check:
        return Check("slow", TEMP, 0.9, Samples(3), independent_by=["host"])

    with open_disk_store(data, [slow()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.1)
    with live_of(data) as live:
        while live.tick():
            pass
        position = live.position
        with open_disk_store(data, [slow()], Receipts(), lambda: WALL) as store:
            store.append(A, 2_000, 0.95)
        while live.tick():
            pass
        [(offset, written)] = [(o, w) for o, w in audit_writes(data).items() if o > position[0]]
        [edge] = written
        assert isinstance(edge, PhaseEntry)
        assert (edge.from_phase, edge.to_phase) == (SeriesPhase.OK, SeriesPhase.PENDING)
        assert live.position == (offset, 0)
        event = live.changes_after(position)
    assert event is None or event.kind == "delta", event
    rows = [] if event is None else [line for line in event.data.split("\n") if line]
    assert rows == []


def test_a_resume_gets_exactly_the_missed_changes(tmp_path: Path) -> None:
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data) as live:
        positions = []
        for lsn in (1, 2, 3, 4):
            audit.append(restored(lsn))
            live.tick()
            positions.append(live.position)
        assert lsns_of(_changed(live, positions[0]).data.split("\n")) == [2, 3, 4]
        assert lsns_of(_changed(live, positions[2]).data.split("\n")) == [4]
        assert live.changes_after(positions[3]) is None


def test_a_resume_inside_a_chunk_gets_the_rest_of_it(tmp_path: Path) -> None:
    """A position names an entry, not a poll: an id from another `query` process
    (which chunked the audit otherwise) resumes exactly too."""
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data) as live:
        live.tick()
        audit.append(restored(1, 2))
        audit.append(restored(3))
        live.tick()  # one delta of both writes
        rows = fresh(data).view.timeline(None, 10)[::-1]
        first_write = fresh(data).view.timeline_positions(None, 10)[::-1][0]
        assert lsns_of(_changed(live, first_write).data.split("\n")) == [2, 3]
        assert len(rows) == 3


def test_an_id_older_than_the_deltas_kept_gets_a_reset(tmp_path: Path) -> None:
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data, kept_deltas=2) as live:
        positions = []
        for lsn in (1, 2, 3, 4):
            audit.append(restored(lsn))
            live.tick()
            positions.append(live.position)
        old = _changed(live, positions[0])
        assert old == Event("reset", positions[3], reset_text(fresh(data).view))
        assert json.loads(old.data)["lsn"] == 4
        # The newest delta dropped ends where the kept ones begin: still exact.
        assert lsns_of(_changed(live, positions[1]).data.split("\n")) == [3, 4]
        assert _changed(live, (-1, -1)).kind == "reset"


def test_a_resume_from_inside_a_dropped_delta_is_a_reset(tmp_path: Path) -> None:
    """A client at the first row of a delta no longer kept lacks that delta's
    other rows: a reset, never a delta of what is kept, which would skip
    them silently. The bound is the dropped delta's last row."""
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data, kept_deltas=1) as live:
        live.tick()  # caught up on the empty audit: what follows is live
        audit.append(restored(1, 2))
        live.tick()  # one delta of two rows
        audit.append(restored(3))
        live.tick()  # the first delta is dropped
        first, second, _ = fresh(data).view.timeline_positions(None, 10)[::-1]
        assert _changed(live, first).kind == "reset"
        assert lsns_of(_changed(live, second).data.split("\n")) == [3]


def test_the_deltas_kept_are_bounded(tmp_path: Path) -> None:
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data, kept_deltas=3) as live:
        for lsn in range(1, 11):
            audit.append(restored(lsn))
            live.tick()
        assert live.kept == 3


@pytest.mark.parametrize("position", [(10**12, 0), UNKNOWN])
def test_an_id_from_the_future_or_unreadable_gets_a_reset(
    tmp_path: Path, position: tuple[int, int]
) -> None:
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data) as live:
        audit.append(restored(1))
        live.tick()
        event = _changed(live, position)
    assert event.kind == "reset" and event.position == live.position


def test_a_reset_of_an_empty_view_has_no_id(tmp_path: Path) -> None:
    data = tmp_path / "data"
    data.mkdir()
    with live_of(data) as live:
        live.tick()
        event = _changed(live, UNKNOWN)
    assert event.kind == "reset" and event.id == ""
    assert json.loads(event.data)["lsn"] == -1


def test_the_renderers_are_the_live_shards_to_choose(tmp_path: Path) -> None:
    """The page's fragments replace the text renderers; the stream only frames."""
    data = tmp_path / "data"
    with (
        audit_writer(data) as audit,
        live_of(
            data,
            render_delta=lambda view, rows: f"{view.lsn}:{len(rows)}",
            render_reset=lambda view: f"all of {view.lsn}",
        ) as live,
    ):
        live.tick()
        audit.append(restored(7, 8))
        live.tick()
        assert _changed(live, (-1, -1)).data == "8:2"
        assert _changed(live, UNKNOWN).data == "all of 8"
    assert delta_text(fresh(data).view, []) == ""


# Following: one event per burst, never more often than the coalescing window.


def _changed(live: LiveShard, after: tuple[int, int]) -> Event:
    """What a client at `after` lacks, where the test knows it lacks something."""
    event = live.changes_after(after)
    assert event is not None
    return event


def follow_in_thread(
    live: LiveShard, after: tuple[int, int] | None = None, **options: Any
) -> tuple[list[Event], Thread]:
    """The follower's events as they come, in a thread; keepalives (None) left
    out, which every caller's 60 s keepalive keeps from coming anyway."""
    events: list[Event] = []

    def send(event: Event | None) -> None:
        if event is not None:
            events.append(event)

    thread = threading.Thread(target=live.follow, args=(after, send), kwargs=options, daemon=True)
    thread.start()
    return events, thread


def test_a_follower_gets_a_catch_up_then_each_change(tmp_path: Path) -> None:
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data) as live:
        audit.append(restored(1))
        live.tick()
        start = live.position
        audit.append(restored(2))
        live.tick()
        events, thread = follow_in_thread(live, start, coalesce=0.01, keepalive=60)
        wait_until(lambda: len(events) == 2)
        assert lsns_of(events[0].data.split("\n")) == [2]
        assert events[1].kind == "reader"  # every connect: the state after its catch-up
        audit.append(restored(3))
        live.tick()
        wait_until(lambda: len(events) == 3)
        assert lsns_of(events[2].data.split("\n")) == [3]
        assert events[2].position == live.position
        assert live.followers == 1
        live.stop()
        thread.join(5)
    assert not thread.is_alive()
    assert live.followers == 0


def test_a_follower_without_an_id_starts_from_now(tmp_path: Path) -> None:
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data) as live:
        audit.append(restored(1))
        live.tick()
        events, thread = follow_in_thread(live, None, coalesce=0.01, keepalive=60)
        wait_until(lambda: len(events) == 1)  # the state, nothing of the past
        audit.append(restored(2))
        live.tick()
        wait_until(lambda: len(events) == 2)
        live.stop()
        thread.join(5)
    assert events[0].kind == "reader"
    assert lsns_of(events[1].data.split("\n")) == [2]


class Gate:
    """A coalescing wait that lasts until `release`, whatever its window: the
    test, not a clock, says when it ends. `windows`: the ones it was given.
    Its length is theirs, so it is false until the first: a wait given is
    told from none by None, not by its truth."""

    def __init__(self) -> None:
        self.windows: list[float] = []
        self.entered = threading.Event()
        self.release = threading.Event()

    def __call__(self, window: float) -> None:
        self.windows.append(window)
        self.entered.set()
        assert self.release.wait(10), "the test never released the window"

    def __len__(self) -> int:
        return len(self.windows)


def test_fifty_writes_within_the_window_arrive_as_one_event(tmp_path: Path) -> None:
    """A burst of 50 writes, each folded by its own tick, all inside one
    coalescing window: one event, holding every entry once, in order. The
    window is held open by a gate until the 50th tick, and the burst starts
    only once the follower is parked, so no clock and no scheduler decides:
    one registered but not yet waiting would see the first writes in its own
    check before parking, and send them at once (a catch-up is not coalesced)."""
    data = tmp_path / "data"
    gate = Gate()
    options: LiveShard.Options = {"coalescing_wait": gate}
    with audit_writer(data) as audit, live_of(data, **options) as live:
        live.tick()
        events, thread = follow_in_thread(live, None, coalesce=60, keepalive=60)
        wait_until(lambda: live.parked == 1)
        assert [e.kind for e in events] == ["reader"]
        for lsn in range(1, 51):
            audit.append(restored(lsn))
            live.tick()
        assert gate.entered.wait(10)  # the first change opened the window
        gate.release.set()  # the window ends after the 50th tick
        wait_until(lambda: len(events) == 2)
        assert gate.windows == [60]
        live.stop()
        thread.join(5)
    _, event = events
    assert lsns_of(event.data.split("\n")) == list(range(1, 51))


def test_parked_counts_the_followers_that_wait_for_a_change(tmp_path: Path) -> None:
    """Not those in a coalescing window, nor those gone: what a test waits on
    before a tick it wants every follower woken by."""
    data = tmp_path / "data"
    gate = Gate()
    with audit_writer(data) as audit, live_of(data, coalescing_wait=gate) as live:
        live.tick()
        assert live.parked == 0
        _, first = follow_in_thread(live, None, coalesce=60, keepalive=60)
        wait_until(lambda: live.parked == 1)
        _, second = follow_in_thread(live, None, coalesce=60, keepalive=60)
        wait_until(lambda: live.parked == 2)
        audit.append(restored(1))
        live.tick()
        wait_until(lambda: len(gate) == 2)  # both left the wait
        assert (live.parked, live.followers) == (0, 2)
        gate.release.set()
        wait_until(lambda: live.parked == 2)  # the change sent, each waits again
        live.stop()
        first.join(5)
        second.join(5)
        assert (live.parked, live.followers) == (0, 0)


def test_an_idle_follower_is_sent_keepalives_and_a_failed_send_frees_it(tmp_path: Path) -> None:
    """A client that went away is found by the next write to it: the keepalive.
    Its send raises, and the follower is gone. No change, no coalescing window."""
    data = tmp_path / "data"
    data.mkdir()
    gate = Gate()
    gate.release.set()
    sent: list[Event | None] = []

    def send(event: Event | None) -> None:
        sent.append(event)
        if len(sent) == 4:
            raise BrokenPipeError("the client went away")

    with live_of(data, coalescing_wait=gate) as live:
        live.tick()
        with pytest.raises(BrokenPipeError):
            live.follow(None, send, keepalive=0.01)
        first = sent[0]
        assert first is not None and first.kind == "reader"
        assert sent[1:] == [None, None, None]
        assert live.followers == 0
        assert gate.windows == []


def test_a_follower_whose_wait_raises_is_no_longer_parked(tmp_path: Path) -> None:
    """A keepalive longer than a lock can wait: the wait itself raises, and the
    follower that leaves by it is counted no more."""
    data = tmp_path / "data"
    data.mkdir()
    with live_of(data) as live:
        live.tick()
        with pytest.raises(OverflowError):
            live.follow(None, lambda event: None, keepalive=2 * threading.TIMEOUT_MAX)
        assert (live.parked, live.followers) == (0, 0)


def test_stop_ends_the_poller_and_every_follower(tmp_path: Path) -> None:
    data = tmp_path / "data"
    data.mkdir()
    with live_of(data) as live:
        poller = threading.Thread(target=live.run, args=(0.01,), daemon=True)
        poller.start()
        events, follower = follow_in_thread(live, None, keepalive=60)
        wait_until(lambda: len(events) == 1)
        live.stop()
        poller.join(5)
        follower.join(5)
        assert not poller.is_alive() and not follower.is_alive()
        assert [e.kind for e in events] == ["reader"]
        after_stop: list[Event | None] = []
        live.follow(None, after_stop.append)  # after stop: returns at once
        live.run(0.01)


def test_stop_cuts_a_coalescing_wait_short(tmp_path: Path) -> None:
    """The wait a LiveShard makes by default, a minute here: a follower woken by
    a change goes from being parked to that wait, with nothing in between."""
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data) as live:
        live.tick()
        events, thread = follow_in_thread(live, None, coalesce=60, keepalive=60)
        wait_until(lambda: live.parked == 1)
        audit.append(restored(1))
        live.tick()
        wait_until(lambda: live.parked == 0)
        assert [e.kind for e in events] == ["reader"]  # the change waits for the window
        live.stop()
        thread.join(5)
    assert not thread.is_alive()


# Bounds on the stream's memory and on a resume's work.


def test_the_first_catch_up_is_not_kept_as_deltas(tmp_path: Path) -> None:
    """A catch-up's chunks are the audit's history, not live changes: a client
    older than where the catch-up ended gets a reset, and the deltas kept are
    live traffic only, however long the audit."""
    data = tmp_path / "data"
    with audit_writer(data) as audit:
        for lsn in range(1, 6):
            audit.append(restored(lsn))
        with live_of(data, writes_per_poll=2) as live:
            while live.tick():
                pass
            assert live.kept == 0
            caught = live.position
            assert _changed(live, (-1, -1)).kind == "reset"
            assert live.changes_after(caught) is None
            audit.append(restored(6))
            live.tick()
            assert live.kept == 1
            assert lsns_of(_changed(live, caught).data.split("\n")) == [6]


def test_a_burst_past_one_polls_bound_moves_the_base_too(tmp_path: Path) -> None:
    """Live traffic of more writes than a tick folds is a catch-up again: its
    chunks are not kept either."""
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data, writes_per_poll=2) as live:
        live.tick()
        audit.append(restored(1))
        live.tick()
        before = live.position
        for lsn in range(2, 7):
            audit.append(restored(lsn))
        while live.tick():
            pass
        live.tick()
        assert _changed(live, before).kind == "reset"
        audit.append(restored(7))
        live.tick()
        assert live.kept == 1


def test_the_rows_kept_are_bounded_and_an_older_resume_is_a_reset(tmp_path: Path) -> None:
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data, kept_rows=3) as live:
        live.tick()
        positions = []
        for first in (1, 3, 5):
            audit.append(restored(first, first + 1))
            live.tick()
            positions.append(live.position)
        assert live.kept == 1  # 2 + 2 rows would pass 3
        assert _changed(live, positions[0]).kind == "reset"
        assert lsns_of(_changed(live, positions[1]).data.split("\n")) == [5, 6]
        audit.append(restored(*range(10, 14)))  # 4 rows: more than the cap alone
        live.tick()
        assert live.kept == 0
        assert _changed(live, positions[2]).kind == "reset"


def test_a_delta_of_exactly_the_rows_kept_is_kept(tmp_path: Path) -> None:
    # The bound is inclusive: a delta of `kept_rows` rows is kept, one more
    # is not (the test above).
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data, kept_rows=3) as live:
        live.tick()
        before = live.position
        audit.append(restored(1, 2, 3))
        live.tick()
        assert live.kept == 1
        assert lsns_of(_changed(live, before).data.split("\n")) == [1, 2, 3]


def _rows_rendered_for_an_old_resume(data: Path, writes: int) -> list[int]:
    rendered: list[int] = []

    def render_delta(view: object, rows: list[object]) -> str:
        rendered.append(len(rows))
        return ""

    with (
        audit_writer(data) as audit,
        live_of(
            data,
            kept_rows=100,
            render_delta=render_delta,
        ) as live,
    ):
        live.tick()
        for lsn in range(1, writes + 1):
            audit.append(restored(lsn))
            live.tick()
        rendered.clear()
        live.changes_after((0, 0))
        live.changes_after(live.position)
        return rendered


def test_the_rows_a_resume_renders_stay_flat_as_the_audit_grows(tmp_path: Path) -> None:
    """`?after=0-0` on a long audit: at most the rows kept (here 100) rendered
    under the lock, at 50 writes as at 1000, past which it is a reset and
    renders none: never the audit's history."""
    assert _rows_rendered_for_an_old_resume(tmp_path / "small", 50) == [50]
    assert _rows_rendered_for_an_old_resume(tmp_path / "large", 1000) == []


def test_a_fold_that_raises_resets_its_followers(tmp_path: Path) -> None:
    """A fold cut by a bug leaves the view moved by the entries it applied, with
    no delta of them: a client must get a reset, never a silent gap."""
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data) as live:
        live.tick()
        start = live.position
        audit.append(restored(1, 2))
        view, _, _ = live.snapshot(lambda view: view)
        applied: list[AuditEntry] = []

        def apply(entry: AuditEntry, offset: int) -> None:
            if applied:
                raise RuntimeError("a bug in the fold")
            applied.append(entry)
            type(view).apply(view, entry, offset)

        vars(view)["apply"] = apply
        with pytest.raises(RuntimeError):
            live.tick()
        event = _changed(live, start)
    assert event.kind == "reset" and json.loads(event.data)["lsn"] == 1


def test_a_fold_that_raises_wakes_its_followers_with_a_reset(tmp_path: Path) -> None:
    """A waiting follower is woken by the failed fold, not by its keepalive (a
    minute here): its reset comes at once."""
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data) as live:
        live.tick()
        events, thread = follow_in_thread(live, None, coalesce=0, keepalive=60)
        wait_until(lambda: len(events) == 1)  # the state on connect
        audit.append(restored(1, 2))
        view, _, _ = live.snapshot(lambda view: view)

        def apply(entry: AuditEntry, offset: int) -> None:
            type(view).apply(view, entry, offset)
            raise RuntimeError("a bug in the fold")

        vars(view)["apply"] = apply
        with pytest.raises(RuntimeError):
            live.tick()
        wait_until(lambda: len(events) >= 2, timeout=10)
        live.stop()
        thread.join(5)
    assert events[1].kind == "reset"
