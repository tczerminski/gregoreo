"""LiveShard: the shard `query` serves, folded by one poller and read by many.

Every answer is the evidence contract's (gregoreo/application/evidence.py)
over the view the poller keeps, with `lsn`; the live stream's changes are
the entries the poller folded, named by their place in audit.log. Tests run
over real data directories, written by a store or by an AuditLog in
`tmp_path`, and poll by hand (`tick`) unless a test is about the poller.
"""

import json
import logging
import math
import os
import threading
import time
from contextlib import ExitStack, contextmanager
from pathlib import Path

import pytest

from gregoreo import open_explorer, open_live_shard, open_series_log
from gregoreo.application.chart import episode_chart
from gregoreo.application.evidence import check, evidence, shard, timeline
from gregoreo.application.facts import fact
from gregoreo.application.live_shard import (
    UNKNOWN,
    Event,
    LiveShard,
    delta_text,
    event_id,
    parse_event_id,
    reset_text,
)
from gregoreo.domain import DeliveryRestored, Labels
from gregoreo.domain.audit import Audited
from gregoreo.domain.episodes import Position, group_key
from gregoreo.infrastructure.audit_log import AUDIT, AuditLog
from gregoreo.infrastructure.disk_medium import DiskMedium, FileOps
from tests.explain_store import WALL, A, B, Receipts, hot, tenant
from tests.stores import open_disk_store

NOW = WALL + 60_000
KEY_A = group_key(Labels.of({"host": "a"}))


@contextmanager
def live_of(data: Path, config=None, **options):
    with open_live_shard(data, config, clock_ms=lambda: NOW, **options) as live:
        yield live


def fresh(data: Path, config=None):
    """The view a fresh fold of the whole audit gives, and its explorer."""
    stack = ExitStack()
    explorer = stack.enter_context(open_explorer(data, config))
    explorer.refresh()
    stack.close()
    return explorer


def fired(data: Path) -> list[int]:
    """hot{host="a"} fired, resolved, fired again (open), hot{host="b"} fired;
    the opening LSNs."""
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        first = store.append(A, 1_000, 0.95)
        store.append(A, 2_000, 0.1)
        second = store.append(A, 3_000, 0.97)
        third = store.append(B, 3_000, 0.99)
    return [first, second, third]


class NoSync(FileOps):
    """A writer's FileOps without the syncs: fifty writes in milliseconds, for
    the tests of timing (the reader sees the same bytes either way)."""

    def fsync(self, fd):
        pass

    def sync_directory(self, path):
        pass


LOG = bytes(range(16))


@contextmanager
def audit_writer(data: Path):
    """An AuditLog on `data`, as `ingest` holds it, without syncs."""
    data.mkdir(exist_ok=True)
    medium = DiskMedium(data, ops=NoSync())
    audit = AuditLog(medium.open(AUDIT))
    audit.recover(LOG)
    audit.finish(LOG)
    try:
        yield audit
    finally:
        medium.close()


def restored(*lsns: int) -> list[Audited]:
    return [Audited(lsn, DeliveryRestored(lsn)) for lsn in lsns]


def lsns_of(rows) -> list[int]:
    return [json.loads(line)["lsn"] for line in rows]


# The answers.


def test_every_answer_is_the_evidence_contracts_with_its_lsn(tmp_path):
    data = tmp_path / "data"
    first, second, _ = fired(data)
    config = tenant(hot())
    expected = fresh(data, config)
    view = expected.view
    with live_of(data, config) as live:
        live.tick()
        answer = live.shard()
        assert answer == {
            **shard(view),
            "reader": {
                "caught_up": True,
                "audit_problem": None,
                "series_problem": None,
                "poller_failure": None,
            },
        }
        assert answer["lsn"] == view.lsn
        assert live.check("hot") == check(view, "hot", expected.definition)
        assert live.alert("hot", KEY_A, first) == evidence(
            view, "hot", KEY_A, first, expected.definition
        )
        assert live.timeline(None, 100) == timeline(view, None, 100)
        assert live.timeline(view.lsn, 1) == timeline(view, view.lsn, 1)
        assert live.check("cold") is None
        assert live.alert("hot", KEY_A, first + 1) is None
        assert live.alert("hot", "0" * 16, first) is None
        assert live.series("hot", KEY_A, first + 1) is None
        chart = live.series("hot", KEY_A, second)
    found = evidence(view, "hot", KEY_A, second, expected.definition)
    with open_series_log(data) as log:
        oracle = episode_chart(log, found, NOW)
    assert chart == {"lsn": view.lsn, **oracle}
    assert [point[1] for point in chart["points"]] == [0.95, 0.1, 0.97]


def test_an_answer_reads_only_what_was_folded_and_nothing_before_the_first_tick(tmp_path):
    data = tmp_path / "data"
    fired(data)
    with live_of(data) as live:
        before = live.shard()
        assert before["lsn"] == -1
        assert before["checks"] == {"live": [], "quarantined": [], "dead": []}
        assert before["reader"]["caught_up"] is False  # nothing read yet
        live.tick()
        assert live.shard()["lsn"] == fresh(data).view.lsn


def test_a_query_starts_with_no_audit_and_follows_the_first_ingest(tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    with live_of(data) as live:
        live.tick()
        empty = live.shard()
        assert empty["lsn"] == -1
        assert empty["reader"]["caught_up"] is True
        assert empty["reader"]["audit_problem"] is None
        assert empty["reader"]["series_problem"] is None
        fired(data)
        live.tick()
        assert live.shard()["lsn"] == fresh(data).view.lsn
        assert [a["check"] for a in live.shard()["open_alerts"]] == ["hot", "hot"]
        # A series appended after the cache's first fold is followed too.
        newest = live.check("hot")["episodes"][0]
        found = live.series("hot", newest["group_key"], newest["opened"]["lsn"])
        assert found["points"] == [[3_000, 0.99]]


def test_a_query_runs_beside_an_ingest_holding_the_lock(tmp_path):
    """No lock, nothing written: the store keeps its directory, and a query reads
    what it appends, each tick."""
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        tree = sorted(os.listdir(data))
        with live_of(data) as live:
            live.tick()
            opened = store.append(A, 1_000, 0.95)
            live.tick()
            assert [a["opened"]["lsn"] for a in live.shard()["open_alerts"]] == [opened]
            assert live.series("hot", KEY_A, opened)["points"] == [[1_000, 0.95]]
        assert sorted(os.listdir(data)) == tree
        store.append(A, 2_000, 0.1)  # the store still writes: its lock was never touched


def test_a_subscribed_check_reads_as_dead_and_answers(tmp_path):
    """A check added with `subscribe` (a test tool) is in no config: its delivery is
    on the check, which no config lists, so it is dead. It must not break an
    answer."""
    data = tmp_path / "data"
    with open_disk_store(data, [], Receipts(), lambda: WALL) as store:
        store.subscribe(hot())
        store.append(A, 1_000, 0.95)
    with live_of(data) as live:
        live.tick()
        assert live.shard()["checks"] == {"live": [], "quarantined": [], "dead": ["hot"]}
        assert live.check("hot")["section"] == "dead"
        assert live.check("hot")["episodes"] == []


def test_the_reader_says_when_the_audit_cannot_be_followed(tmp_path):
    """The query's own problem: what was folded stays, with the reason beside it."""
    data = tmp_path / "data"
    fired(data)
    with live_of(data) as live:
        live.tick()
        lsn = live.shard()["lsn"]
        os.remove(data / AUDIT)
        live.tick()
        answer = live.shard()
    assert answer["reader"]["audit_problem"] == "audit.log is gone"
    assert answer["lsn"] == lsn
    assert len(answer["open_alerts"]) == 2


# Chunks: the first catch-up never holds the lock for the whole audit.


def test_the_explorer_refreshes_in_bounded_chunks_and_returns_each_entry_with_its_place(
    tmp_path,
):
    data = tmp_path / "data"
    with audit_writer(data) as audit:
        audit.append(restored(1, 2))
        audit.append(restored(3))
        audit.append(restored(4))
    with open_explorer(data, None) as explorer:
        assert not explorer.caught_up
        rows = explorer.refresh(2)
        assert [entry.lsn for _, entry in rows] == [1, 2, 3]
        assert rows[0][0][0] == rows[1][0][0] < rows[2][0][0]
        assert [position[1] for position, _ in rows] == [0, 1, 0]
        assert rows[-1][0] == explorer.view.position
        assert not explorer.caught_up
        assert [entry.lsn for _, entry in explorer.refresh(2)] == [4]
        assert explorer.caught_up


def test_a_long_audit_is_folded_a_chunk_per_tick_and_ends_as_a_fresh_fold(tmp_path):
    data = tmp_path / "data"
    fired(data)
    with live_of(data, writes_per_poll=1) as live:
        seen = []
        while True:
            more = live.tick()
            answer = live.shard()
            seen.append(answer["lsn"])
            if not more:
                break
            assert answer["reader"]["caught_up"] is False
        assert answer["reader"]["caught_up"] is True
        assert seen == sorted(seen) and len(set(seen)) > 3
        assert {k: v for k, v in answer.items() if k != "reader"} == shard(fresh(data).view)


# The live stream: deltas, resume, reset.


def test_an_event_id_is_the_position_and_parses_back():
    assert event_id((120, 3)) == "120-3"
    assert parse_event_id("120-3") == (120, 3)
    assert event_id((-1, -1)) == ""  # nothing folded: no position
    for text in ["", "120", "-1--1", "01-2", "1-02", "1-2-3", " 1-2", "1-2 ", "a-b", "1_0-2"]:
        assert parse_event_id(text) is None, text
    assert parse_event_id("9" * 19 + "-0") == (int("9" * 19), 0)
    assert parse_event_id("9" * 20 + "-0") is None  # past any offset a file can have
    assert parse_event_id("１-2") is None  # digits are ASCII digits


def test_a_new_write_is_one_delta_named_by_its_last_entrys_position(tmp_path):
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data) as live:
        audit.append(restored(1))
        live.tick()
        start = live.position
        assert live.changes_after(start) is None  # nothing new
        audit.append(restored(2, 3))
        live.tick()
        event = live.changes_after(start)
        assert event == Event("delta", live.position, event.data)
        assert event.id == event_id(live.position)
        assert lsns_of(event.data.split("\n")) == [2, 3]


def test_a_delta_is_the_folded_entries_as_fact_rows_one_per_line(tmp_path):
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data) as live:
        audit.append(restored(1, 2))
        live.tick()
        event = live.changes_after((-1, -1))
        offset = live.position[0]
    rows = [
        fact(entry, Position(offset, index))
        for index, entry in enumerate(fresh(data).view.timeline(None, 10)[::-1])
    ]
    assert event.data.split("\n") == [
        json.dumps(row, ensure_ascii=False, allow_nan=False, separators=(",", ":")) for row in rows
    ]


def test_a_resume_gets_exactly_the_missed_changes(tmp_path):
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data) as live:
        positions = []
        for lsn in (1, 2, 3, 4):
            audit.append(restored(lsn))
            live.tick()
            positions.append(live.position)
        assert lsns_of(live.changes_after(positions[0]).data.split("\n")) == [2, 3, 4]
        assert lsns_of(live.changes_after(positions[2]).data.split("\n")) == [4]
        assert live.changes_after(positions[3]) is None


def test_a_resume_inside_a_chunk_gets_the_rest_of_it(tmp_path):
    """A position names an entry, not a poll: an id from another `query` process
    (which chunked the audit otherwise) resumes exactly too."""
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data) as live:
        audit.append(restored(1, 2))
        audit.append(restored(3))
        live.tick()  # one delta of both writes
        rows = fresh(data).view.timeline(None, 10)[::-1]
        first_write = fresh(data).view.timeline_positions(None, 10)[::-1][0]
        assert lsns_of(live.changes_after(first_write).data.split("\n")) == [2, 3]
        assert len(rows) == 3


def test_an_id_older_than_the_deltas_kept_gets_a_reset(tmp_path):
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data, kept_deltas=2) as live:
        positions = []
        for lsn in (1, 2, 3, 4):
            audit.append(restored(lsn))
            live.tick()
            positions.append(live.position)
        old = live.changes_after(positions[0])
        assert old == Event("reset", positions[3], reset_text(fresh(data).view))
        assert json.loads(old.data)["lsn"] == 4
        # The newest delta dropped ends where the kept ones begin: still exact.
        assert lsns_of(live.changes_after(positions[1]).data.split("\n")) == [3, 4]
        assert live.changes_after((-1, -1)).kind == "reset"


def test_the_deltas_kept_are_bounded(tmp_path):
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data, kept_deltas=3) as live:
        for lsn in range(1, 11):
            audit.append(restored(lsn))
            live.tick()
        assert live.kept == 3


@pytest.mark.parametrize("position", [(10**12, 0), UNKNOWN])
def test_an_id_from_the_future_or_unreadable_gets_a_reset(tmp_path, position):
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data) as live:
        audit.append(restored(1))
        live.tick()
        event = live.changes_after(position)
    assert event.kind == "reset" and event.position == live.position


def test_a_reset_of_an_empty_view_has_no_id(tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    with live_of(data) as live:
        live.tick()
        event = live.changes_after(UNKNOWN)
    assert event.kind == "reset" and event.id == ""
    assert json.loads(event.data)["lsn"] == -1


def test_the_renderers_are_the_live_shards_to_choose(tmp_path):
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
        audit.append(restored(7, 8))
        live.tick()
        assert live.changes_after((-1, -1)).data == "8:2"
        assert live.changes_after(UNKNOWN).data == "all of 8"
    assert delta_text(fresh(data).view, []) == ""


# Following: one event per burst, never more often than the coalescing window.


def follow_in_thread(live, after=None, **options):
    events: list[Event | None] = []
    thread = threading.Thread(
        target=live.follow, args=(after, events.append), kwargs=options, daemon=True
    )
    thread.start()
    return events, thread


def wait_until(predicate, timeout=10.0):
    deadline = time.monotonic() + timeout
    while not predicate():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.005)


def test_a_follower_gets_a_catch_up_then_each_change(tmp_path):
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data) as live:
        audit.append(restored(1))
        live.tick()
        start = live.position
        audit.append(restored(2))
        live.tick()
        events, thread = follow_in_thread(live, start, coalesce=0.01, keepalive=60)
        wait_until(lambda: len(events) == 1)
        assert lsns_of(events[0].data.split("\n")) == [2]
        audit.append(restored(3))
        live.tick()
        wait_until(lambda: len(events) == 2)
        assert lsns_of(events[1].data.split("\n")) == [3]
        assert events[1].position == live.position
        assert live.followers == 1
        live.stop()
        thread.join(5)
    assert not thread.is_alive()
    assert live.followers == 0


def test_a_follower_without_an_id_starts_from_now(tmp_path):
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data) as live:
        audit.append(restored(1))
        live.tick()
        events, thread = follow_in_thread(live, None, coalesce=0.01, keepalive=60)
        wait_until(lambda: live.followers == 1)
        audit.append(restored(2))
        live.tick()
        wait_until(lambda: len(events) == 1)
        live.stop()
        thread.join(5)
    assert lsns_of(events[0].data.split("\n")) == [2]


def test_fifty_writes_within_the_window_arrive_as_at_most_two_events(tmp_path):
    """The poller every 200 ms, the stream at most one event per 250 ms: a burst
    of 50 writes (here in well under 250 ms) is one or two events, holding
    every entry once, in order."""
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data) as live:
        poller = threading.Thread(target=live.run, args=(0.2,), daemon=True)
        poller.start()
        events, thread = follow_in_thread(live, None, keepalive=60)
        wait_until(lambda: live.followers == 1)
        began = time.monotonic()
        for lsn in range(1, 51):
            audit.append(restored(lsn))
        took = time.monotonic() - began
        wait_until(lambda: live.position[0] > 0 and live.changes_after(live.position) is None)
        time.sleep(0.6)  # past any second window
        live.stop()
        thread.join(5)
        poller.join(5)
    assert took < 0.25, f"the burst took {took:.3f} s, not within the window"
    assert 1 <= len(events) <= 2
    assert sum((lsns_of(e.data.split("\n")) for e in events), []) == list(range(1, 51))


def test_an_idle_follower_is_sent_keepalives_and_a_failed_send_frees_it(tmp_path):
    """A client that went away is found by the next write to it: the keepalive.
    Its send raises, and the follower is gone."""
    data = tmp_path / "data"
    data.mkdir()
    sent: list[Event | None] = []

    def send(event):
        sent.append(event)
        if len(sent) == 3:
            raise BrokenPipeError("the client went away")

    with live_of(data) as live:
        live.tick()
        with pytest.raises(BrokenPipeError):
            live.follow(None, send, keepalive=0.01)
        assert sent == [None, None, None]
        assert live.followers == 0


def test_stop_ends_the_poller_and_every_follower(tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    with live_of(data) as live:
        poller = threading.Thread(target=live.run, args=(0.01,), daemon=True)
        poller.start()
        events, follower = follow_in_thread(live, None, keepalive=60)
        wait_until(lambda: live.followers == 1)
        live.stop()
        poller.join(5)
        follower.join(5)
        assert not poller.is_alive() and not follower.is_alive()
        assert events == []
        live.follow(None, events.append)  # after stop: returns at once
        live.run(0.01)


def test_stop_cuts_a_coalescing_wait_short(tmp_path):
    data = tmp_path / "data"
    with audit_writer(data) as audit, live_of(data) as live:
        live.tick()
        events, thread = follow_in_thread(live, None, coalesce=60, keepalive=60)
        wait_until(lambda: live.followers == 1)
        audit.append(restored(1))
        live.tick()
        time.sleep(0.05)  # the follower is in its coalescing wait now
        live.stop()
        thread.join(5)
    assert not thread.is_alive()


def test_a_poller_that_fails_stops_and_says_so(tmp_path, caplog):
    data = tmp_path / "data"
    fired(data)
    with open_explorer(data, None) as explorer:

        class Broken:
            problem = None

            def poll(self):
                raise RuntimeError("a bug in the cache")

        live = LiveShard(explorer, Broken())
        with caplog.at_level(logging.ERROR):
            live.run(0.01)  # returns: the poller stopped
        reader = live.shard()["reader"]
    assert reader["poller_failure"] == "RuntimeError: a bug in the cache"
    assert "query's poller stopped" in caplog.text


def test_infinite_and_nan_values_answer_as_json(tmp_path):
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        opened = store.append(A, 1_000, math.inf)
        store.append(A, 2_000, math.nan)
    with live_of(data) as live:
        live.tick()
        chart = live.series("hot", KEY_A, opened)
    assert chart["points"] == [[1_000, "+Inf"], [2_000, "NaN"]]
    json.dumps(chart, allow_nan=False)


def test_the_poller_folds_chunk_after_chunk_without_waiting_while_behind(tmp_path):
    """While the audit is behind, the next tick is at once: the interval (here a
    minute) is only waited once the poll reached the file's end."""
    data = tmp_path / "data"
    with audit_writer(data) as audit:
        for lsn in (1, 2, 3, 4):
            audit.append(restored(lsn))
    with live_of(data, writes_per_poll=1) as live:
        poller = threading.Thread(target=live.run, args=(60,), daemon=True)
        poller.start()
        wait_until(lambda: live.shard()["lsn"] == 4 and live.shard()["reader"]["caught_up"])
        live.stop()
        poller.join(5)
    assert not poller.is_alive()


def test_the_default_clock_is_the_wall_clock_in_ms(tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    before = time.time_ns() // 1_000_000
    with open_live_shard(data, None) as live:
        now = live._clock_ms()
    assert before <= now <= time.time_ns() // 1_000_000
