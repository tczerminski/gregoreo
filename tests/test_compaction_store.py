"""The store runs compactions (docs/adr/0040).

LogWriter has the `.col` protocol (tests/test_compaction.py, and every crash
of it in tests/test_compaction_crashes.py). Here the store drives it:
`compaction_begin`, `compaction_write` in slices, `compaction_commit`, which
appends the SegmentCompacted fact (synced and audited, like RetentionForced)
and retires the `.seg`, and `compaction_abort`. Each returns False once the
job is cancelled: retention deleted its segment, or another is open.

The claim under test is that a `.col` is no second source of truth: compaction
changes nothing observable. So besides the protocol's own tests, a
never-compacting twin (tests/stores.py's KeepingLog) runs the same script, and
a long time-lapse drives rolls, compaction, retention, drops, a check added
mid-run and restarts together under a fake clock, checking at every simulated
hour against a plain list of samples.
"""

import contextlib
import copy
import functools
import itertools
import os
import random
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, replace
from typing import Any, override

import pytest
from hypothesis import HealthCheck, event, given, settings
from hypothesis import strategies as st

from gregoreo.facts.domain import (
    Labels,
    Projection,
    Recorded,
    RetentionForced,
    Sample,
    SampleAppended,
    SegmentCompacted,
    SeriesDefined,
    SeriesId,
)
from gregoreo.facts.domain.audit import OperatorDropEntry, SegmentCompactedEntry, TTLDropEntry
from gregoreo.facts.domain.checks import (
    Alert,
    AlertChanged,
    Check,
    Debounce,
    Duration,
    Notification,
    Samples,
    SeriesPhase,
    SeriesPhaseChanged,
)
from gregoreo.facts.domain.checks.phases import Window
from gregoreo.facts.infrastructure import compacted
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.compacted import Built, Skimmed
from gregoreo.facts.infrastructure.event_log import Encoded
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import SegmentInfo, compacted_name, segment_name
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, WALCorrupted
from gregoreo.ingest import open_store
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.admission import BatchResult
from gregoreo.ingest.application.config import Config, Retention
from gregoreo.ingest.application.ports import EventLog
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from gregoreo.verify import verify_log
from tests import medium_tools, restart_tools
from tests.delivering import Receiver, delivering
from tests.faults import for_each_failure
from tests.forked import Forked
from tests.stores import (
    KeepingLog,
    compact_inline,
    copied,
    events_from,
    locked_reader,
    log_of,
    memory_events,
    open_full_read_store,
    open_keeping_store,
    open_test_configured_store,
    open_test_store,
    read_segment,
    spy,
    whole_records,
    with_log,
    writer_of,
)
from tests.test_retention import Clock, Recorder

CPU = {"__name__": "cpu"}
LOG = bytes(16)
# Small segments: one batch of three series per segment, so every
# append_batch below rolls (tests/test_compaction_crashes.py uses the same).
SEGMENT_SIZE = 64


def batch_at(t: int) -> list[tuple[dict[str, str], int, float]]:
    return [({**CPU, "host": h}, t, t / 3 + i) for i, h in enumerate("abc")]


def store_on(
    m: MemoryMedium,
    clock: Callable[[], int] | None = None,
    retention: Retention | None = None,
    projections: Iterable[Projection] = (),
    log: Callable[..., EventLog[Encoded]] = LogWriter,
) -> TimeSeriesStore:
    shard_log = log(m, SEGMENT_SIZE, new_log_id=lambda: LOG)
    return with_log(
        TimeSeriesStore(shard_log, projections, clock=clock or Clock(0), retention=retention),
        shard_log,
        m,
    )


def _forms(m: MemoryMedium) -> list[str]:
    return [n for n in m.names() if n.startswith("wal/")]


def _rolled(m: MemoryMedium, batches: int, **kwargs: Any) -> TimeSeriesStore:
    """A store with `batches` batches written, each its own segment."""
    store = store_on(m, **kwargs)
    for t in range(1, batches + 1):
        store.append_batch(batch_at(t))
    return store


# --- the protocol -----------------------------------------------------------------


def test_compact_through_the_store_appends_and_audits_the_fact() -> None:
    m, recorder = MemoryMedium(), Recorder()
    store = _rolled(m, 4, projections=[recorder])
    before = [r for r in log_of(store).replay(0)]
    oldest = log_of(store).segments()[0]
    assert compact_inline(store) == oldest.start
    # The fact, after the `.col` is complete and before the `.seg` goes: one
    # form remains, the `.col`, and every record reads as before.
    assert compacted_name(oldest.start) in m.names()
    assert segment_name(oldest.start) not in m.names()
    facts = [r for r in log_of(store).replay(0) if isinstance(r.event, SegmentCompacted)]
    assert [r for r in log_of(store).replay(0) if r not in facts] == before
    [fact] = facts
    assert isinstance(fact.event, SegmentCompacted)
    assert (fact.event.start, fact.event.end) == (oldest.start, oldest.end)
    # Audited, as RetentionForced is: a domain fact, not data (docs/adr/0031).
    assert SegmentCompactedEntry(fact.lsn, fact.event) in list(store.audit())
    # Dispatched to a plain projection, as on replay (below).
    assert recorder.events.count(fact.event) == 1
    store.close()
    # Replay dispatches it the same way, once.
    replayed = Recorder()
    store_on(m.crash(), projections=[replayed]).close()
    assert replayed.events.count(fact.event) == 1


def test_compactable_passes_through_the_log() -> None:
    m = MemoryMedium()
    store = _rolled(m, 1)  # each batch rolls: one closed segment, the hot tail
    assert store.compactable() is None
    store.append_batch(batch_at(2))
    assert store.compactable() == store.compactable() == 0
    store.close()


def test_backlog_drains_oldest_first() -> None:
    # A backlog drains oldest first: six `.seg` files (five closed and the
    # active one), written before compaction existed (no compaction call
    # while they were written). Compaction drains them one at a time,
    # oldest first, never the newest closed one; a restart after the
    # second continues with the third.
    m = MemoryMedium()
    store = _rolled(m, 5)
    starts = [s.start for s in log_of(store).segments()]
    assert _forms(m) == [segment_name(s) for s in starts]
    assert len(starts) == 6
    assert compact_inline(store) == starts[0]
    assert compact_inline(store) == starts[1]
    store.close()
    m = m.crash()
    store = store_on(m)
    assert compact_inline(store) == starts[2]
    assert compact_inline(store) == starts[3]
    # The two facts filled the active segment of these tiny segments, but a
    # start never rolls (docs/adr/0029), and compaction's own facts roll
    # nothing either: the newest closed (starts[4]) and the active one stay
    # out of compaction, and the loop below finds nothing more. The next
    # batch would roll; the rule is the same then, one segment further.
    while compact_inline(store) is not None:
        pass
    segments = log_of(store).segments()
    assert [s.compacted for s in segments] == [True] * (len(segments) - 2) + [False] * 2
    assert _forms(m) == [
        *(compacted_name(s.start) for s in segments[:-2]),
        *(segment_name(s.start) for s in segments[-2:]),
    ]
    store.close()


def test_begin_refuses_a_segment_that_is_not_the_compactable_one() -> None:
    m = MemoryMedium()
    store = _rolled(m, 4)
    first, second, *_ = [s.start for s in log_of(store).segments()]
    files = medium_tools.files(m)
    assert store.compaction_begin(second) is False  # not the oldest
    assert store.compaction_begin(12345) is False  # no such segment
    assert medium_tools.files(m) == files  # nothing written
    assert store.compaction_begin(first) is True
    # Another is open: compactable() says none, and a second begin is refused.
    assert store.compactable() is None
    assert store.compaction_begin(first) is False
    store.compaction_abort(first)
    assert store.compactable() == first
    store.close()


def test_write_and_commit_of_a_job_not_open_are_cancelled() -> None:
    m = MemoryMedium()
    store = _rolled(m, 4)
    start = store.compactable()
    assert start is not None
    built = compacted.build(LOG, start, read_segment(m, start))
    files = medium_tools.files(m)
    # Never begun, or begun for another segment: the caller drops the job.
    assert store.compaction_write(start, built.records) is False
    assert store.compaction_write(start, []) is False
    assert store.compaction_commit(start, built.physical_hash) is False
    assert medium_tools.files(m) == files
    assert store.compaction_begin(start)
    # An empty slice is one of the open job's, so its answer says whether
    # `start`'s job is open: other tests ask it that.
    assert store.compaction_write(start, []) is True
    other = log_of(store).segments()[1].start
    assert store.compaction_write(other, built.records) is False
    assert store.compaction_commit(other, built.physical_hash) is False
    store.compaction_abort(other)  # not the open one: a no-op
    assert compacted_name(start) in m.names()
    store.close()


def test_abort_deletes_the_col_and_keeps_the_seg() -> None:
    m = MemoryMedium()
    store = _rolled(m, 4)
    start = store.compactable()
    assert start is not None
    built = compacted.build(LOG, start, read_segment(m, start))
    files = medium_tools.files(m)
    assert store.compaction_begin(start)
    assert store.compaction_write(start, built.records[:2])
    store.compaction_abort(start)
    assert medium_tools.files(m) == files  # as before the begin
    assert store.compaction_write(start, built.records) is False
    # It may begin again, and then commit.
    assert compact_inline(store) == start
    store.close()


def test_commit_with_wrong_hash_aborts() -> None:
    # The child said one hash, the `.col` written hashes to another: the
    # job is a failed one. The `.col` goes, the `.seg` stays, no fact is
    # written, and the next compaction may take the segment again.
    m = MemoryMedium()
    store = _rolled(m, 4)
    start = store.compactable()
    assert start is not None
    built = compacted.build(LOG, start, read_segment(m, start))
    files, events = medium_tools.files(m), list(log_of(store).replay(0))
    assert store.compaction_begin(start)
    assert store.compaction_write(start, built.records)
    assert store.compaction_commit(start, bytes(32)) is False
    assert medium_tools.files(m) == files
    assert list(log_of(store).replay(0)) == events
    assert store.compactable() == start
    assert compact_inline(store) == start
    store.close()


def test_commit_of_a_col_that_does_not_seal_aborts() -> None:
    # Records with no COL_END: the seal refuses (CompactionFailed), and the
    # store cancels the job instead of failing stop: the `.seg` is valid.
    m = MemoryMedium()
    store = _rolled(m, 4)
    start = store.compactable()
    assert start is not None
    built = compacted.build(LOG, start, read_segment(m, start))
    files = medium_tools.files(m)
    assert store.compaction_begin(start)
    assert store.compaction_write(start, built.records[:-1])
    assert store.compaction_commit(start, built.physical_hash) is False
    assert medium_tools.files(m) == files
    assert store.compactable() == start
    store.close()


def _half_compacted(
    m: MemoryMedium, clock: Clock, retention: Retention | None
) -> tuple[TimeSeriesStore, int, Built]:
    """Three closed segments, and the oldest's job begun with three records written."""
    store = _rolled(m, 3, clock=clock, retention=retention)
    start = store.compactable()
    assert start is not None
    built = compacted.build(LOG, start, read_segment(m, start))
    assert store.compaction_begin(start)
    assert store.compaction_write(start, built.records[:3])
    return store, start, built


@pytest.mark.parametrize("how", ["ttl", "forced"])
def test_retention_cancels_compaction(how: str) -> None:
    # Retention wins over compaction. A segment deleted while it is being
    # compacted cancels its job: the partial `.col` goes with it, the
    # store's next calls answer False, and recovery finds nothing to repair.
    m, clock = MemoryMedium(), Clock(0)
    if how == "ttl":
        retention = Retention(ttl_ms=10)
    else:
        # Within the TTL, but over a disk limit only the next batch crosses,
        # and the oldest segment's deletion alone brings it back under: what
        # a dry run holds after that batch, less the oldest segment's `.seg`
        # and partial `.col`, plus room for the RetentionForced record.
        dry, oldest, _ = _half_compacted(dry_m := MemoryMedium(), Clock(0), None)
        held = dry_m.size(segment_name(oldest)) + dry_m.size(compacted_name(oldest))
        dry.append_batch(batch_at(100))
        retention = Retention(ttl_ms=10**9, max_disk_bytes=log_of(dry).size() - held + 100)
        dry.close()
    store, start, built = _half_compacted(m, clock, retention)
    assert compacted_name(start) in m.names()
    # The closed segments before the batch: its roll closes the active one,
    # which the TTL keeps (the newest closed always stays), so the TTL
    # deletes exactly these.
    closed = [s.start for s in log_of(store).segments()[:-1]]
    clock.now = 100  # with the TTL of 10: every sample before is past it
    store.append_batch(batch_at(100))  # rolls; retention deletes segment `start`
    assert start not in [s.start for s in log_of(store).segments()]
    assert store.compaction_write(start, built.records[3:]) is False
    assert store.compaction_commit(start, built.physical_hash) is False
    store.compaction_abort(start)  # harmless: nothing is open
    assert not [n for n in m.names() if n.endswith(".col")]
    # Each deletion a fact, the TTL's too: the oldest is the job's segment.
    forced = [r.event for r in log_of(store).replay(0) if isinstance(r.event, RetentionForced)]
    if how == "forced":
        assert [(f.start, f.reason) for f in forced] == [(start, "max_disk_bytes")]
    else:
        assert closed[0] == start
        assert len(closed) == 3
        assert [(f.start, f.reason) for f in forced] == [(s, "ttl") for s in closed]
    # A later job of another segment is not held back by the cancelled one.
    store.append_batch(batch_at(101))
    later = store.compactable()
    assert later is not None
    assert compact_inline(store) == later
    files = medium_tools.files(m)
    events = list(log_of(store).replay(0))
    store.close()
    # Recovery is clean: it reads what the store had, and its repairs
    # (finish_recovery) find nothing to do. The log's, not a store's: a
    # store's start may write facts of its own (a ConfigApplied, a
    # DeliveryRestored), though it never rolls.
    m = m.crash()
    assert memory_events(_copy_medium(m)) == events
    log = LogWriter(m, SEGMENT_SIZE)
    list(log.recover()[1])
    log.finish_recovery()
    log.close()
    assert medium_tools.files(m) == files


def test_retention_of_an_older_segment_leaves_the_open_job_alone() -> None:
    # Retention deletes the oldest segment, a `.col` already, while the next
    # one's job is open: that job is not the deleted segment's, so it goes on
    # and commits. (ingest's Compactor interleaves slices with batches: this is
    # the ordinary case, not a corner.) A store that forgot every job at any
    # delete would answer False here and leave the log's job open: an orphan
    # partial `.col`, and compactable() None until a restart.
    m, clock = MemoryMedium(), Clock(0)
    store = store_on(m, clock=clock, retention=Retention(ttl_ms=98))
    for t in (1, 2, 3):  # three closed segments, one batch each
        clock.now = t
        store.append_batch(batch_at(t))
    oldest, second, *_ = [s.start for s in log_of(store).segments()]
    assert compact_inline(store) == oldest
    built = compacted.build(LOG, second, read_segment(m, second))
    assert store.compaction_begin(second)
    assert store.compaction_write(second, built.records[:2])
    clock.now = 100  # cutoff 2: segment `oldest` (t=1) goes, `second` (t=2) stays
    store.append_batch(batch_at(100))
    assert log_of(store).segments()[0].start == second
    assert compacted_name(oldest) not in m.names()
    assert store.compaction_write(second, built.records[2:])
    assert store.compaction_commit(second, built.physical_hash)
    assert log_of(store).segments()[0].compacted
    store.close()


def test_every_failure_around_a_store_compaction_recovers_one_form_per_segment() -> None:
    # The store's whole job under SQLite-style failures (tests/faults.py):
    # rolls, then begin, slices, commit (the fact, synced and audited) and
    # the `.seg`'s delete, failing at every write and every delete in turn
    # (test_compaction_crashes.py sweeps the log's steps; this sweeps the
    # store's). After each, a restart must find what the run wrote durably,
    # unchanged by compaction: the records, the audit with the fact exactly when the
    # fact is in the log, one form per segment, no `.col` without its fact,
    # and nothing left for a second recovery to repair.
    complete = MemoryMedium()
    _scenario(complete, [])
    full = {r.lsn: r.event for r in log_of(store_on(complete.crash())).replay(0)}
    returned: list[int] = []

    def check(m: MemoryMedium) -> None:
        store = store_on(m)
        records = list(log_of(store).replay(0))
        audit = [e for e in store.audit() if isinstance(e, SegmentCompactedEntry)]
        segments = log_of(store).segments()
        store.close()
        # Records read as before: those the run wrote, unchanged, and every
        # batch that returned among them.
        events = {r.lsn: r.event for r in records}
        # A prefix of the complete run's: a crash loses only a tail, and
        # compaction changes no record. This store's own start writes
        # nothing a store with no checks and nothing owed would add.
        assert list(events.items()) == list(full.items())[: len(events)]
        read = {e.sample.timestamp for e in events.values() if isinstance(e, SampleAppended)}
        assert set(returned) <= read
        # The audit holds the fact if and only if the log does.
        facts = [(r.lsn, r.event) for r in records if isinstance(r.event, SegmentCompacted)]
        assert [(e.lsn, e.compacted) for e in audit] == facts
        # One form per segment; a `.col` only with its fact.
        names = set(m.names())
        for segment in segments[:-1]:
            forms = {segment_name(segment.start), compacted_name(segment.start)} & names
            assert len(forms) == 1, forms
            if compacted_name(segment.start) in names:
                assert any(event.start == segment.start for _, event in facts)
        # A second recovery repairs nothing: byte for byte the same files.
        # The log's, not a store's: a store's start may write facts of its
        # own (it never rolls, but a ConfigApplied is a record).
        files = medium_tools.files(m)
        log = LogWriter(m, SEGMENT_SIZE, new_log_id=lambda: LOG)
        list(log.recover()[1])
        log.finish_recovery()
        log.close()
        assert medium_tools.files(m) == files

    def scenario(m: MemoryMedium) -> None:
        returned.clear()
        _scenario(m, returned)

    assert for_each_failure(scenario, check, deletes=True) > 20


def _scenario(m: MemoryMedium, returned: list[int]) -> None:
    store = store_on(m)
    for t in (1, 2, 3):
        store.append_batch(batch_at(t))
        returned.append(t)
    assert compact_inline(store) is not None
    store.close()


# --- a forced deletion reads what it deletes, and nothing else --------------------


def _limited(m: MemoryMedium) -> tuple[Any, ...]:
    """A store whose three oldest segments are `.col`, about to delete exactly the
    oldest (by a disk limit, within the TTL) at its next batch's roll; that
    batch, and the oldest segment's start."""

    def built(m: MemoryMedium, limit: int | None = None) -> TimeSeriesStore:
        # Each segment compacted as soon as it can be: the log then grows by
        # about a `.col` per batch, and never passes the limit before its time.
        retention = Retention(ttl_ms=10**12, max_disk_bytes=limit)
        store = store_on(m, clock=Clock(0), retention=retention)
        for t in range(1, 7):
            store.append_batch(batch_at(t))
            compact_inline(store)
        return store

    # The limit, measured on a twin built alike: what the log holds after
    # the next batch, less the oldest `.col`, plus room for the
    # RetentionForced record. In force from the start, as a config is.
    twin = MemoryMedium()
    dry = built(twin)
    oldest = log_of(dry).segments()[0].start
    dry.append_batch(batch_at(7))
    limit = log_of(dry).size() - twin.size(compacted_name(oldest)) + 200
    dry.close()
    store = built(m, limit)
    segments = log_of(store).segments()
    assert segments[0].start == oldest  # nothing deleted yet
    assert all(s.compacted for s in segments[:3])
    return store, batch_at(7), oldest


def _forced_starts(store: TimeSeriesStore) -> list[int]:
    """The starts every RetentionForced names (a whole read: every `.col` expanded)."""
    return [r.event.start for r in log_of(store).replay(0) if isinstance(r.event, RetentionForced)]


def test_a_forced_deletion_skims_the_deleted_col_once_and_expands_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The deleted segment is read once, by the log's delete (its catalog
    # check), which hands the store each series' newest time in it for the
    # trim; the next segment, a `.col` too, is not read at all. Neither is
    # expanded: the delete skims the deleted one (compacted.skim, no block
    # decoded), and a read that went on into the next would expand it
    # whole, between two frames, while the disk is filling.
    m = MemoryMedium()
    store, batch, oldest = _limited(m)
    assert log_of(store).segments()[1].compacted  # the next one is a `.col` too
    expanded: list[object] = []
    skimmed: list[object] = []
    real_expand, real_skim = compacted.expand, compacted.skim
    monkeypatch.setattr(compacted, "expand", spy(real_expand, expanded.append))
    monkeypatch.setattr(compacted, "skim", spy(real_skim, skimmed.append))
    store.append_batch(batch)
    assert (len(skimmed), len(expanded)) == (1, 0)
    # Exactly the oldest went (read after counting: a whole read expands all).
    assert log_of(store).segments()[0].start > oldest
    assert _forced_starts(store) == [oldest]
    store.close()


def test_a_corrupt_next_segment_does_not_fail_the_deletion_of_the_oldest() -> None:
    # Only the deleted segment is read: damage in the one after it is for
    # whoever reads that one (a restart refuses it), not this deletion's.
    m = MemoryMedium()
    store, batch, oldest = _limited(m)
    after = log_of(store).segments()[1].start
    entries = m.content(compacted_name(after))
    lsn, rtype, payload = whole_records(m, compacted_name(after))[1]
    entries[1] = (lsn, rtype, b"\xff" * len(payload))
    m.replace(compacted_name(after), entries)
    store.append_batch(batch)  # no WALCorrupted: the damaged one isn't read
    assert log_of(store).segments()[0].start == after
    assert compacted_name(oldest) not in m.names()
    store.close()


def test_a_corrupt_deleted_segment_stops_the_store_and_a_local_restart_deletes_it() -> None:
    # The oldest `.col` is damaged; the disk limit then deletes it. The
    # RetentionForced is written first and synced, then the log's delete
    # reads the segment (its catalog check and the trim: this process wrote
    # it, so read it), finds the damage and raises before deleting anything:
    # the store stops (fail-stop, as on any WALCorrupted), leaving the fact
    # and the segment. Options for the order were reading first (a damaged
    # segment then leaves no fact; but the delete must read it again for its
    # catalog check, two reads per deletion) or this, one read.
    #
    # A full-read restart replays every retained segment, this one too, so
    # it refuses the log. A local start (production's) doesn't read it: its
    # fact says it went, so the start deletes it unread and starts.
    m = MemoryMedium()
    store, batch, oldest = _limited(m)
    entries = m.content(compacted_name(oldest))
    lsn, rtype, payload = whole_records(m, compacted_name(oldest))[1]
    entries[1] = (lsn, rtype, b"\xff" * len(payload))
    m.replace(compacted_name(oldest), entries)
    with pytest.raises(WALCorrupted):
        store.append_batch(batch)
    assert compacted_name(oldest) in m.names()
    m = m.crash()
    full = functools.partial(LogWriter, new_reader=locked_reader(full_read=True))
    copy = _copy_medium(m)
    # And a torn tail, as a kill mid-append leaves: a repair, cut only once
    # nothing refused the log.
    copy.tear(copy_active := max(n for n in copy.names() if n.endswith(".seg")))
    before = medium_tools.files(copy)
    assert before[copy_active] != medium_tools.files(m)[copy_active]
    with pytest.raises(WALCorrupted):
        store_on(copy, clock=Clock(0), retention=Retention(ttl_ms=10**12), log=full)
    assert medium_tools.files(copy) == before  # refused before any repair
    store_on(m, clock=Clock(0), retention=Retention(ttl_ms=10**12)).close()
    assert compacted_name(oldest) not in m.names()


def _copy_medium(m: MemoryMedium) -> MemoryMedium:
    from tests.test_quarantine import copy_of

    return copy_of(m)


def test_a_store_closed_mid_compaction_restarts_with_the_seg() -> None:
    # A crash (or a close) between the writes: the partial `.col` has no
    # fact, so recovery deletes it and the `.seg` holds.
    m = MemoryMedium()
    store = _rolled(m, 4)
    start = store.compactable()
    assert start is not None
    built = compacted.build(LOG, start, read_segment(m, start))
    assert store.compaction_begin(start)
    assert store.compaction_write(start, built.records[:2])
    store.close()
    m = m.crash()
    store = store_on(m)
    assert compacted_name(start) not in m.names()
    assert store.compactable() == start
    assert compact_inline(store) == start
    store.close()


# --- the reference log ------------------------------------------------------------


def test_the_keeping_log_appends_the_same_fact_and_keeps_the_seg() -> None:
    subject_m, twin_m = MemoryMedium(), MemoryMedium()
    subject = _rolled(subject_m, 4)
    twin = _rolled(twin_m, 4, log=KeepingLog)
    assert compact_inline(subject) == compact_inline(twin) == 0
    # The same records at the same LSNs, the fact included.
    assert list(log_of(subject).replay(0)) == list(log_of(twin).replay(0))
    assert list(subject.audit()) == list(twin.audit())
    assert segment_name(0) in twin_m.names()
    assert compacted_name(0) not in twin_m.names()
    # The same next segment; the twin's sizes are the subject's.
    assert subject.compactable() == twin.compactable()
    assert log_of(subject).size() == log_of(twin).size()
    for store in (subject, twin):
        store.close()
    # A restart keeps the `.seg` the fact names, and counts it as its `.col`.
    subject = store_on(subject_m.crash())
    twin = store_on(twin_m.crash(), log=KeepingLog)
    assert list(log_of(subject).replay(0)) == list(log_of(twin).replay(0))
    assert log_of(subject).size() == log_of(twin).size()
    assert subject.compactable() == twin.compactable() != 0
    # And it refuses what LogWriter refuses: a fact must name a `.seg` there.
    for store in (subject, twin):
        store.close()


def test_the_keeping_log_refuses_as_the_log_writer_does() -> None:
    m = MemoryMedium()
    store = _rolled(m, 4, log=KeepingLog)
    log = log_of(store)
    with pytest.raises(ValueError, match="not the compactable one"):
        log.begin_compaction(1)
    with pytest.raises(ValueError, match="no sealed compaction"):
        log.retire_segment(0)
    built = compacted.build(LOG, 0, read_segment(m, 0))
    assert store.compaction_begin(0)
    with pytest.raises(ValueError, match="after the end"):
        log.write_compaction([built.records[-1], built.records[0]])
    assert store.compaction_write(0, built.records)
    with pytest.raises(ValueError, match="after the end"):
        log.write_compaction(built.records[:1])
    digest, size = log.seal_compaction()
    # The size the `.col` would have: what the builder's records take on a medium.
    assert (digest, size) == (
        built.physical_hash,
        sum(HEADER_SIZE + len(p) for _, p in built.records),
    )
    with pytest.raises(ValueError, match="no durable SegmentCompacted"):
        log.retire_segment(0)
    end = log.segments()[0].end
    with pytest.raises(ValueError, match="size"):
        log.append(SegmentCompacted(0, end, digest, size + 1))
    log.append(SegmentCompacted(0, end, digest, size))
    with pytest.raises(ValueError, match="committed"):
        log.abort_compaction()
    log.retire_segment(0)
    assert segment_name(0) in m.names()
    log.abort_compaction()  # none open: a no-op
    store.close()
    # A `.col` the reference never writes is LogWriter's to judge: one no
    # fact names, beside its `.seg`, is leftover work, deleted at recovery.
    m = m.crash()
    m.open(compacted_name(end))  # beside the next segment's `.seg`, empty
    store = store_on(m, log=KeepingLog)
    assert compacted_name(end) not in m.names()
    store.close()


def test_open_memory_store_compacts() -> None:
    # The composition root's store has the methods too (no Config needed).
    m = MemoryMedium()
    with open_test_store(m, segment_size=SEGMENT_SIZE) as store:
        for t in range(1, 5):
            store.append_batch(batch_at(t))
        assert compact_inline(store) == 0


def _decided_unit(t: int) -> list[Any]:
    """One sample of a series the store's batches never name, and the two
    decisions it caused, as the write path records them (docs/adr/0049): in
    the sample's own record, after it."""
    series = SeriesId(1_000)
    fired = SeriesPhaseChanged(
        "cpu_high",
        "0123456789abcdef",
        series,
        SeriesPhase.PENDING,
        SeriesPhase.FIRING,
        Window(t, 3),
    )
    alert = AlertChanged(
        "cpu_high", "0123456789abcdef", Labels(()), series, Alert.State.OK, Alert.State.FIRING
    )
    defined = [SeriesDefined(series, Labels.of({**CPU, "host": "z"}))] if t == 1 else []
    return [*defined, SampleAppended(series, Sample(t, 9.0)), fired, alert]


def test_a_segment_with_decisions_compacts_reads_as_before_and_is_deleted() -> None:
    # Its `.col` built through the store's protocol, then read whole (a
    # replay expands it) with every decision at its LSN and with its cause,
    # then deleted by the TTL, which skims it for its definitions and drops.
    m, clock = MemoryMedium(), Clock(0)
    # The log held here, not read back from the store, which holds it without
    # its encoding (its port, Log): this writes past the store.
    shard_log = LogWriter(m, SEGMENT_SIZE, new_log_id=lambda: LOG)
    store = with_log(
        TimeSeriesStore(shard_log, clock=clock, retention=Retention(ttl_ms=10)), shard_log, m
    )
    store.append_batch(batch_at(1))
    # Into the active segment, past the store's admission: the write path
    # does not record decisions yet, and the log holds them as it will. After
    # a batch: the series' ID, above the batch's, is then defined after theirs.
    list(shard_log.append_encoded([LogWriter.encode(_decided_unit(t)) for t in (1, 2)]))
    for t in (2, 3):
        store.append_batch(batch_at(t))
    before = list(log_of(store).replay(0))
    decided = [r for r in before if isinstance(r.event, SeriesPhaseChanged | AlertChanged)]
    assert len(decided) == 4
    samples = {r.lsn: r.event for r in before if isinstance(r.event, SampleAppended)}
    # Each decision's cause: its sample, 25 bytes (one sample entry) back,
    # or 25 + the phase change's own bytes for the alert change after it.
    for r in decided:
        assert r.cause is not None
        assert isinstance(r.event, SeriesPhaseChanged | AlertChanged)
        assert samples[r.cause].series_id == r.event.series_id
        assert r.lsn - r.cause in (25, 25 + 45 + len("cpu_high"))
    holding = max(s.start for s in log_of(store).segments() if s.start <= decided[0].lsn)
    assert holding < log_of(store).segments()[-1].start  # closed
    while not {s.start: s for s in log_of(store).segments()}[holding].compacted:
        assert compact_inline(store) is not None
    after = [r for r in log_of(store).replay(0) if not isinstance(r.event, SegmentCompacted)]
    assert after == before
    skimmed: list[Skimmed] = []
    real_skim = compacted.skim
    clock.now = 100  # with the TTL of 10: every sample before is past it
    with pytest.MonkeyPatch.context() as patch:

        def skim(col: Iterable[tuple[int, int, bytes]]) -> Skimmed:
            skimmed.append(real_skim(col))
            return skimmed[-1]

        patch.setattr(compacted, "skim", skim)
        store.append_batch(batch_at(100))
    assert log_of(store).segments()[0].start > holding
    assert compacted_name(holding) not in m.names()
    lsns = {r.lsn for r in decided}
    assert [r for s in skimmed for r in s.events if r.lsn in lsns] == decided
    store.close()


# --- the time-lapse ---------------------------------------------------------------
#
# The testing culture's "time-lapse scenario" (context, ADR 0024): a fake
# clock drives a long run through every mechanism compaction meets (rolls,
# compaction after each, retention by TTL and by a disk limit, TTL and
# operator drops, a check added mid-run, restarts), and at every simulated
# hour the run is held to a model a reader can check by eye: a plain list of
# the samples written. A never-compacting twin (KeepingLog) runs the same
# script; its decisions, audit and /status must be the compacting store's.

_SCRAPE = 15_000  # ms: Prometheus' default scrape interval
_HOUR = 3_600_000
_DAY = 24 * _HOUR
_EPOCH = 1_800_000_000_000  # an ordinary wall time, in ms; not 0, to catch a lost offset


def _labels(host: int) -> dict[str, str]:
    return {**CPU, "host": f"h{host}"}


def _key(labels: Mapping[str, str]) -> tuple[Any, ...]:
    return tuple(sorted(dict(labels).items()))


def _value(host: int, t: int) -> float:
    # A ramp per host, 0 to 119.5 in steps of 0.5 over an hour, each host
    # at its own phase: the hot check fires on every host about once an
    # hour and resolves, so decisions keep coming, and the values have one
    # decimal digit, the codec's common case.
    return ((t // _SCRAPE + 17 * host) % 240) * 0.5


# The hot check's debounces in the fixed runs: two scrapes to fire, one to
# resolve, in data time. The drawn runs draw them (DEBOUNCES).
HOT_DEBOUNCES: tuple[Debounce, Debounce] = (Duration(_SCRAPE * 2), Duration(_SCRAPE))


def _hot(debounces: tuple[Debounce, Debounce] = HOT_DEBOUNCES) -> Check:
    debounce, resolve_debounce = debounces
    return Check(
        "hot",
        CPU,
        110.0,
        debounce=debounce,
        resolve_debounce=resolve_debounce,
        independent_by=["host"],
    )


def _flap() -> Check:
    # The check added mid-run: it warms up from the hot tail, with every
    # older segment compacted.
    return Check("flap", CPU, 115.0, debounce=Samples(2), independent_by=["host"])


class Forced:
    """A plain projection that keeps the start of every segment a RetentionForced
    names: live, and again on each replay (a set, so twice is once)."""

    def __init__(self) -> None:
        self.starts: set[int] = set()

    def apply(self, entry: Recorded) -> None:
        if isinstance(entry.event, RetentionForced):
            self.starts.add(entry.event.start)


class TimeLapse:
    """Two stores in lockstep under one fake clock: the subject on LogWriter, which
    compacts after every roll, and the twin on KeepingLog, which takes the
    same compaction calls and keeps its `.seg`. `model` is the plain
    reference: every sample written, by labels; an operator drop forgets
    its series' samples.

    The scenario drives it with `scrape`, `drop`, `add_check`, `reopen` and
    `checkpoint`, the last at every simulated hour.
    """

    def __init__(
        self,
        *,
        ttl: int,
        segment_size: int,
        max_disk_bytes: int | None = None,
        seed: int = 0,
        reopen_every: int = 1,
        debounces: tuple[Debounce, Debounce] = HOT_DEBOUNCES,
    ) -> None:
        self.ttl = ttl
        # Every how many checkpoints `latest` is compared with a store reopened
        # on a copy (checkpoint). Each reopen replays the whole log, every
        # `.col` expanded twice (recovery's prepass, then the replay): an
        # hourly one took the default run from 11 s to 40 s.
        self.reopen_every = reopen_every
        self.checkpoints = 0
        self.latest_compared = 0
        # Resends compared after a disk limit forced a deletion: what the
        # drawn runs report (event), to show they reach the case.
        self.resent_after_forced = 0
        self.retention = Retention(ttl, max_disk_bytes=max_disk_bytes)
        self.segment_size = segment_size
        self.clock = Clock(_EPOCH)
        self.rng = random.Random(seed)
        self.media = [MemoryMedium(), MemoryMedium()]
        # The same seed: both fail on the same calls, as long as both are
        # called alike, which the equal pending lists below check.
        self.receivers = [
            restart_tools.Receiver(seed, rate=0.02),
            restart_tools.Receiver(seed, rate=0.02),
        ]
        self.checks: list[Callable[[], Check]] = [functools.partial(_hot, debounces)]
        self.model: dict[tuple[Any, ...], list[tuple[int, float]]] = {}
        # Every segment the subject ever had, by start, as last seen: what
        # retention may have deleted since.
        self.seen: dict[int, SegmentInfo] = {}
        # Wall time minus the TTL at the last roll: the cutoff retention used.
        self.cutoff: int | None = None
        self.sizes: list[tuple[int, int]] = []  # (time, the subject log's size)
        self.reopens = 0
        self.forced = Forced()
        self.compared = 0  # notifications sent, already compared between the twins
        # The last hourly window read (checkpoint), read again at each restart;
        # the whole log until the first checkpoint (no restart comes before
        # one, _run).
        self.window = (0, 2**63)
        self.full_reads = 0  # restarts compared with a full-read start
        self.held_checked = 0  # checkpoints whose memory bound held
        # Where an hour, or a restart, is compared: in children (time_lapse),
        # or in this process if None.
        self.beside: Forked | None = None
        self._open()

    # The stores -------------------------------------------------------------------

    def _config(self) -> Config:
        return Config(self.retention, self.segment_size, tuple(c() for c in self.checks))

    def _open(self) -> None:
        # Every start of the subject is a local one (it reads the hot tail and
        # checks every older segment by name, form and size), so each is held
        # to the full read, its oracle, on a copy of what it starts from:
        # copied before the start, which repairs its medium. The oracle's
        # receiver is a copy of the subject's too, so a start that delivers
        # meets the same failures on both.
        oracle = None
        if any(n.startswith("wal/") for n in self.media[0].names()):
            oracle = (copied(self.media[0]), copy.deepcopy(self.receivers[0]))
        subject = open_test_configured_store(
            self.media[0], self._config(), self.receivers[0], self.clock, projections=[self.forced]
        )
        if oracle is not None:
            compare = functools.partial(self._against_full_read, subject, *oracle)
            if self.beside is None:
                compare()
            else:
                self.beside.check(f"the restart after hour {self.checkpoints - 1}", compare)
                # And its reads of the subject again, on the store the run goes
                # on with (_meet says why).
                self._observed(subject)
                subject.read_series({}, *self.window)
                restart_tools.held(subject)
            # Counted here, as a child's count goes with it: one that failed
            # fails the run.
            self.full_reads += 1
        twin = open_keeping_store(
            self.media[1], self._config(), self.receivers[1], self.clock, subject.log_id
        )
        self.stores = [subject, twin]
        # A start never rolls, even when the facts after the last roll filled
        # the active segment: the next batch rolls, as live does, so no
        # retention runs here and the cutoff stays the last roll's.
        # Asserted, where this once noted a start's roll and its cutoff.
        last = max(self.seen, default=None)
        self._noted()
        assert last is None or max(self.seen) == last

    def _against_full_read(
        self, subject: TimeSeriesStore, medium: MemoryMedium, receiver: Receiver
    ) -> None:
        """The local start `subject` answers as a full-read start of the same log."""
        full = open_full_read_store(medium, self._config(), receiver, self.clock, subject.log_id)
        try:
            # What _observed compares across a restart, and the last hourly
            # window (checkpoint), which falls anywhere within what
            # retention keeps, so in segments a local start never read.
            # The oracle on a copy of the subject's receiver, not a quiet
            # one: a start owes nothing here (_settle), but were it to
            # deliver, a quiet receiver would leave `pending` differing for
            # no fault of the start's. Options were a quiet receiver (what
            # the checkpoint's reopened copy uses: it compares reads only)
            # or this.
            assert self._observed(subject) == self._observed(full)
            a, b = self.window
            assert self._plain(subject.read_series({}, a, b)) == self._plain(
                full.read_series({}, a, b)
            )
            # What each comparison is for, beside what the run compares anyway:
            # - `_observed`'s pending, audit and status: an `add_check`
            #   restart has no other check of them. `reopen` compares live
            #   with restart only when the config is unchanged, and the
            #   checkpoint's reopened copy (same config) compares reads; a
            #   local start that wrote its ConfigApplied but not its audit
            #   record passes both, and fails here.
            # - The reads (`_observed`'s window and the hourly one): a wrong
            #   read of a segment a local start skipped is also caught by the
            #   next checkpoint against the model, since the full read
            #   answers as the model does. Kept because they name the start
            #   as the cause, at the restart and not an hour later, and the
            #   hourly window reaches the oldest half of the TTL, which the
            #   fixed window never does. Options were dropping them (one
            #   full-read store less per restart, the reads only) or this.
            # And the same memory: a local start holds what the full read
            # holds once it evicted below the hot tail.
            assert restart_tools.held(subject) == restart_tools.held(full)
        finally:
            full.close()

    def close(self) -> None:
        for store in self.stores:
            store.close()

    def verify(self) -> None:
        """`gregoreo verify`'s read of the subject's medium accepts it, whole."""
        report = verify_log(self.media[0], self._config())
        segments = log_of(self.stores[0]).segments()
        assert (report.segments, report.start) == (len(segments), segments[0].start)

    def _do[T](self, call: Callable[[TimeSeriesStore], T]) -> list[T]:
        """`call` on both stores; notes a roll (and so retention's cutoff) if any."""
        before = log_of(self.stores[0]).segments()[-1].start
        results = [call(store) for store in self.stores]
        self._noted()
        if log_of(self.stores[0]).segments()[-1].start != before:
            self.cutoff = self.clock() - self.ttl
        if before not in {s.start for s in log_of(self.stores[0]).segments()}:
            # The segment active before the call took the call's samples, then
            # rolled and went in the same call (a disk limit right at the
            # roll), so its newest time was never seen: at most now, as no
            # sample is newer than the clock. _kept_from then promises no
            # sample the segment held.
            self.seen[before] = replace(self.seen[before], newest_timestamp=self.clock())
        return results

    def _noted(self) -> None:
        subject, twin = (writer_of(s).segments() for s in self.stores)
        # Same rolls: the same boundaries and newest times, whatever the form.
        assert [(s.start, s.end, s.newest_timestamp) for s in subject] == [
            (s.start, s.end, s.newest_timestamp) for s in twin
        ]
        for segment in subject:
            self.seen[segment.start] = segment

    def _compact(self) -> None:
        """Compact on both stores whatever is compactable, oldest first."""
        subject, twin = self.stores
        while (start := subject.compactable()) is not None:
            assert twin.compactable() == start
            for store in self.stores:
                assert compact_inline(store, start) == start
        assert twin.compactable() is None

    # The script -------------------------------------------------------------------

    def scrape(self, t: int, hosts: Iterable[int]) -> None:
        self.clock.now = t
        batch = [(_labels(h), t, _value(h, t)) for h in hosts]
        results = self._do(lambda store: store.append_batch(batch))
        assert results[0].lsns == results[1].lsns
        assert not results[0].rejected
        assert not results[0].duplicates
        for labels, ts, value in batch:
            self.model.setdefault(_key(labels), []).append((ts, value))
        self._compact()

    def drop(self, host: int) -> None:
        dropped = self._do(lambda store: store.drop_series({"host": f"h{host}"}, "decommissioned"))
        assert [ids for ids, _ in dropped[0]] == [ids for ids, _ in dropped[1]]
        self.model.pop(_key(_labels(host)), None)
        self._compact()

    def _settle(self) -> None:
        """Deliver until nothing is owed and nothing rolls: a restart then writes
        nothing (it delivers, like any start, and never rolls)."""
        rate = [n.rate for n in self.receivers]
        for n in self.receivers:
            n.rate = 0.0
        try:
            for _ in range(3):
                end = log_of(self.stores[0]).segments()[-1].end
                self._do(lambda store: store.roll_and_retain())
                self._compact()
                if log_of(self.stores[0]).segments()[-1].end == end:
                    break
            else:  # pragma: no cover - a deliver that writes every time is a bug
                raise AssertionError("deliver keeps writing")
        finally:
            for n, r in zip(self.receivers, rate, strict=True):
                n.rate = r
        assert not self.stores[0].owed

    def reopen(self) -> None:
        """Close both and open them again: nothing observable changes."""
        self._settle()
        before = [self._observed(store) for store in self.stores]
        self.close()
        self.media = [m.crash() for m in self.media]
        self._open()
        assert [self._observed(store) for store in self.stores] == before
        self.reopens += 1

    def add_check(self) -> None:
        """A restart with one check more: it warms up from the hot tail."""
        self._settle()
        self.close()
        self.checks.append(_flap)
        self._open()
        self._compact()

    # What is observable --------------------------------------------------------------

    def _observed(self, store: TimeSeriesStore) -> tuple[Any, ...]:
        window = (self.clock() - self.ttl // 2, self.clock() - self.ttl // 4)
        return (
            [restart_tools.plain(n) for n in store.owed],
            list(store.audit()),
            store.status_view(),
            # Whole: what a restart answers, the live store answers too
            # (live equals restart, ADR 0029). Before it, a sample past the TTL in an idle shard
            # and one in a segment a disk limit deleted were filtered here.
            store.latest({}),
            [
                (s.start, s.end, s.newest_timestamp, s.compacted)
                for s in writer_of(store).segments()
            ],
            self._scanned(store, *window),
            self._plain(store.read_series({}, *window)),
        )

    @staticmethod
    def _plain(rows: list[tuple[SeriesId, Labels, Sample]]) -> list[tuple[Any, ...]]:
        # Comparable with ==: the values here are never NaN (_value).
        return [(sid, labels, s.timestamp, s.value) for sid, labels, s in rows]

    @staticmethod
    def _as_model(rows: Iterable[tuple[Any, ...]]) -> list[tuple[Any, ...]]:
        """A read API answer (_plain) as the model keeps samples: (labels, time,
        value), sorted as the model is; the read's own order is compared
        between the twins whole (checkpoint)."""
        return sorted((_key(dict(labels.pairs)), t, v) for _, labels, t, v in rows)

    def _scanned(self, store: TimeSeriesStore, a: int, b: int) -> list[tuple[Any, ...]]:
        """The same window read by scanning the log's events (`read`): what
        `read_series` is held to beside the model, through the log's other
        read path (a `.col` expanded whole, not read through its index).

        From the first segment with a sample at or after `a`, up to the first
        sample at or after `b`: every batch here has one time for all its
        samples, and times only grow, so the log is in time order and a
        window is a contiguous run of it. A short read, so a `.col` is
        expanded only where the window is.
        """
        # The live series by `latest`: one it leaves out has no sample
        # retention kept, so none in the window.
        live = {i: _key(dict(labels.pairs)) for i, labels, _ in store.latest({})}
        segments = [
            s
            for s in log_of(store).segments()
            if s.newest_timestamp is not None and s.newest_timestamp >= a
        ]
        if not segments:
            return []
        found = []
        reader = events_from(log_of(store), segments[0].start)
        try:
            for entry in reader:
                if not isinstance(entry.event, SampleAppended):
                    continue
                sample = entry.event.sample
                if sample.timestamp >= b:
                    break
                if sample.timestamp >= a and entry.event.series_id in live:
                    found.append((live[entry.event.series_id], sample.timestamp, sample.value))
        finally:
            reader.close()
        return sorted(found)

    def _resend(self, now: int) -> list[tuple[Any, ...]]:
        """Each series' oldest sample the model has within the TTL, as it was sent."""
        oldest = now - self.ttl
        resend = []
        for key, samples in self.model.items():
            kept = [(t, v) for t, v in samples if t >= oldest]
            # A series whose only kept sample is its newest too: its resend
            # is the newest again (a duplicate live and after a restart, as
            # the newest time is kept by both), still never written.
            if kept:
                resend.append((dict(key), *kept[0]))
        return resend

    def _kept_from(self) -> int:
        """The oldest sample time retention promises to keep: within the TTL, and
        after the newest sample of every segment deleted (a disk limit deletes
        within the TTL). Every batch has one time and lies in one segment, so
        the samples kept are exactly those from here on."""
        first = log_of(self.stores[0]).segments()[0].start
        gone = [s.newest_timestamp for s in self.seen.values() if s.start < first]
        return max([self.clock() - self.ttl, *(t + 1 for t in gone if t is not None)])

    def _modelled(self, a: int, b: int) -> list[tuple[Any, ...]]:
        return sorted(
            (k, t, v) for k, samples in self.model.items() for t, v in samples if a <= t < b
        )

    def checkpoint(self) -> None:
        """Hold the hour to everything `_compare` compares, there or in a child, then
        the live stores to the memory bound and a random window. What the run
        carries on is the same either way: draws, counts, calls on the live
        stores."""
        sent = [receiver.sent[self.compared :] for receiver in self.receivers]
        self.compared += len(sent[0])
        resend = None
        if self.checkpoints % self.reopen_every == 0:
            resend = self._resend(self.clock())
            if resend and self.forced.starts:
                self.resent_after_forced += 1
            self.latest_compared += 1
        a = self.rng.randrange(self._kept_from(), self.clock() + 1)
        b = a + self.rng.randrange(1, 2 * _HOUR)
        self.window = (a, b)
        if self.beside is None:
            self._compare(sent, resend)
        else:
            self.beside.check(
                f"hour {self.checkpoints}", functools.partial(self._compare, sent, resend)
            )
            self._meet(resend)
        # What follows the resend is judged here in both ways, once: these reads
        # must reach the live stores, so a child would only make them twice (48 s
        # of CPU for the two-day run, not 35). A failure names its hour in the
        # note (_run).
        subject = self.stores[0]
        self._held_bounded(subject)
        # A random window within what retention keeps reads as the model
        # says, on both.
        modelled = self._modelled(a, b)
        read = [self._plain(store.read_series({}, a, b)) for store in self.stores]
        # The read API's own answer, order and IDs included, is the twin's:
        # `.col` segments read through their index as `.seg` ones by a scan.
        assert read[0] == read[1]
        assert self._as_model(read[0]) == modelled
        for store in self.stores:
            assert self._scanned(store, a, b) == modelled
        self.sizes.append((self.clock(), log_of(subject).size()))
        self.checkpoints += 1

    def _meet(self, resend: list[tuple[Any, ...]] | None) -> None:
        """Every read and write `_compare` makes on the live stores, in its order,
        once a child has compared a copy of them.

        A read may leave something behind (a cache, a position; a segment a
        local start skipped counts as read from its first read on, and is then
        checked as it is deleted), and so may a refused write. In the child
        that goes with the copy, and a store that is wrong only after being
        read would pass. So the run goes on with stores that met the same
        calls, and the next hour's child compares them. After the fork, never
        before: a call here may mend what the compare is to find, as a write
        refreshes what an idle store would answer wrongly.

        The answers are the child's to judge; only what must hold for the
        script to go on is asserted here. Options were the calls that are known
        to leave something today (cheaper, and wrong with the next cache) or
        all of them (this, held by test_stores_compared_in_a_child_meet_the_same_calls).
        """
        subject = self.stores[0]
        for store in self.stores:
            list(store.owed)
        for store in self.stores:
            store.status_view()
        assert not any(s.compaction_write(start, []) for s in self.stores for start in self.seen)
        if resend is not None:
            subject.latest({})
            subject.read_series({}, 0, 2**63)
            for result in self._do(lambda store: store.append_batch(resend)):
                assert _answered(result)[2] == 0

    def _compare(
        self, sent: list[list[Notification]], resend: list[tuple[Any, ...]] | None
    ) -> None:
        """The stores as they are now, against each other, the model and a restart.
        `sent`: what each receiver sent since the last hour; `resend`: what is
        sent again this hour, when the stores are compared with a reopened copy."""
        subject, twin = self.stores
        now = self.clock()
        # The twin decided, delivered, audited and reports the same. What was
        # sent is compared as it grows, the audit as its file: the same
        # entries make the same bytes, and comparing bytes costs no decode
        # (the store's audit() reads the whole file; reopen() compares that).
        assert [restart_tools.plain(n) for n in sent[0]] == [
            restart_tools.plain(n) for n in sent[1]
        ]
        assert [restart_tools.plain(n) for n in subject.owed] == [
            restart_tools.plain(n) for n in twin.owed
        ]
        assert medium_tools.files(self.media[0])[AUDIT] == medium_tools.files(self.media[1])[AUDIT]
        assert subject.status_view() == twin.status_view()
        # The forms: the active and the newest closed segment are `.seg`,
        # every older one a `.col`, and no compaction is left open.
        segments = writer_of(subject).segments()
        hot = min(2, len(segments))
        assert [s.compacted for s in segments] == [True] * (len(segments) - hot) + [False] * hot
        # (An empty slice is written to an open job alone, whichever segment's.)
        assert not any(s.compaction_write(start, []) for s in self.stores for start in self.seen)
        wal = [n for n in self.media[0].names() if n.startswith("wal/")]
        assert wal == [s.name for s in segments]  # no `.col` beside a `.seg`, none stray
        assert not [s for s in log_of(twin).segments() if s.compacted]
        named = {e.start for e in log_of(twin).manifest() if e.compacted}
        assert named == {s.start for s in segments if s.compacted}
        if self.retention.max_disk_bytes is not None:
            # What makes a disk limit force the same deletions on both. Only
            # then: after a restart the twin builds each compacted segment
            # again to know its size (KeepingLog.size).
            assert log_of(subject).size() == log_of(twin).size()
        # Retention: every segment gone was wholly past the TTL at the roll
        # that deleted it (or a disk limit forced it, and said so), and the
        # oldest kept one that retention could have deleted is not.
        first = segments[0].start
        for start, segment in self.seen.items():
            if start < first:
                newest = segment.newest_timestamp
                assert (
                    start in self.forced.starts
                    or newest is None
                    or (self.cutoff is not None and newest < self.cutoff)
                )
        if len(segments) > 2 and self.cutoff is not None:
            newest = segments[0].newest_timestamp
            if self.retention.max_disk_bytes is None:
                assert newest is not None
                assert newest >= self.cutoff
            else:  # a forced delete may leave a segment of facts alone oldest
                assert newest is None or newest >= self.cutoff
        # `latest`, live, is what a store reopened now answers (live equals
        # restart, ADR 0029): the subject's log copied and opened at the
        # same time, so nothing of
        # the run moves. No tolerance: a sample past the TTL, or in a
        # segment retention deleted, is in neither. With the same config, so
        # the copy's start writes no ConfigApplied of its own (it never
        # rolls either way: retention runs at the next batch's roll, as
        # live). A receiver that is up, so the copy's start delivers what it
        # owes quietly, to nobody.
        if resend is not None:
            reopened = delivering(
                open_store(_copy_medium(self.media[0]), self._config(), Clock(now)),
                restart_tools.Receiver(),
                Clock(now),
            )
            try:
                assert subject.latest({}) == reopened.latest({})
                # The whole log through the read API, as `latest`: what a
                # restart answers, no tolerance (an idle shard's segments
                # past the TTL are not deleted until a roll, and the read
                # leaves their samples out as a restart's eviction does);
                # and the model's samples from where retention promises to
                # keep them. Not the twin's whole read too: it scans a day
                # of `.seg` every time, and the twin is compared with the
                # subject on every window read (checkpoint).
                whole = self._plain(subject.read_series({}, 0, 2**63))
                assert whole == self._plain(reopened.read_series({}, 0, 2**63))
                assert self._as_model(whole) == self._modelled(self._kept_from(), 2**63)
                # And a resend: each series' oldest sample within the
                # TTL, sent again, is answered as the reopened store answers
                # it, a duplicate or out of order (a disk limit may have
                # deleted its segment). Never written, as its time is not
                # after the series' newest: the run goes on unchanged. To
                # both stores, which answer alike (_do keeps them in step).
                expected = _answered(reopened.append_batch(resend))
                for result in self._do(lambda store: store.append_batch(resend)):
                    assert _answered(result) == expected
                assert expected[2] == 0
            finally:
                reopened.close()

    def _held_bounded(self, subject: TimeSeriesStore) -> None:
        """The registry's memory is bounded by the hot tail, not the TTL: at most
        the samples in the log at or after `hot_tail_start()`, plus one per
        live series (its newest, kept below the hot tail for the order
        check). The first term counted here by a scan of the hot tail.

        By `replay(hot)`: the catalog's definitions below the hot tail (no
        samples among them), then the hot tail's events. Options were
        `events_from(log, hot)`, which reads the whole retained log
        (`replay(0)`) every hour, a `.col` expanded each time, or this."""
        hot = log_of(subject).hot_tail_start()
        in_hot_tail = sum(
            1
            for r in log_of(subject).replay(hot)
            if r.lsn >= hot and isinstance(r.event, SampleAppended)
        )
        live = len(restart_tools.snapshot_now(subject).last_timestamps)
        assert len(subject.held({})) <= in_hot_tail + live
        self.held_checked += 1


def _answered(result: BatchResult) -> tuple[Any, ...]:
    """A batch's answer, comparable across stores: what was refused (as what), the
    duplicates, and how many were written."""
    return (
        [(i, type(error).__name__) for i, error in result.rejected],
        list(result.duplicates),
        sum(lsn is not None for lsn in result.lsns),
    )


def _wal_bytes(m: MemoryMedium) -> int:
    return sum(m.size(n) for n in m.names() if n.startswith("wal/"))


@dataclass(frozen=True)
class Hour:
    """One simulated hour of a time-lapse's script.

    `hosts`: who is scraped; `gap`: minutes [from, to) with no scrape at all
    (a network outage, a restarted scraper); `drop`: a host the operator
    drops at the hour's end; `add_check`: a restart at the hour's end with
    one check more; `reopen`: a restart at the hour's end, with nothing
    else changed.
    """

    hosts: tuple[int, ...]
    gap: tuple[int, int] = (0, 0)
    drop: int | None = None
    add_check: bool = False
    reopen: bool = False


def _run(lapse: TimeLapse, hours: list[Hour]) -> None:
    t = _EPOCH
    for n, hour in enumerate(hours):
        try:
            for i in range(_HOUR // _SCRAPE):
                if not hour.gap[0] <= i * _SCRAPE // 60_000 < hour.gap[1]:
                    lapse.scrape(t, hour.hosts)
                t += _SCRAPE
            lapse.clock.now = t - 1  # the hour's end, scraped or not
            lapse.checkpoint()
            if hour.drop is not None:
                lapse.drop(hour.drop)
            if hour.add_check:
                lapse.add_check()
            if hour.reopen:
                lapse.reopen()
        except Exception as error:
            # A child's failure names its own hour, and is heard in a later one.
            error.add_note(f"the script was in hour {n}")
            raise


def _hosts(hour: int, series: int) -> tuple[int, ...]:
    """Who is scraped in `hour`, out of a pool of 4/3 `series` hosts: two thirds of
    `series` throughout, a third that leaves at hour 20 (so a roll a TTL
    later drops them), and a third that joins at hour 26. 12 gives hosts
    0-7 throughout, 8-11 leaving, 12-15 joining: 8 to 12 series."""
    stay, group = 2 * series // 3, series // 3
    return tuple(
        h
        for h in range(stay + 2 * group)
        if h < stay or (h < stay + group and hour < 20) or (h >= stay + group and hour >= 26)
    )


# The long run is opt-in (`-m timelapse`, deselected by pytest's addopts): a
# week over 36 series and 200 drawn scripts here, the same two through the
# Compactor in tests/test_compactor.py. The two weeks took 24 and 18 minutes in
# one process, and take 9 each with their hours compared in children
# (time_lapse), side by side on 10 CPUs under `-n logical --dist worksteal`; CI
# runs them nightly (.github/workflows/nightly.yml). The default suite keeps two
# days.
_LONG = pytest.mark.timelapse

# How many of a fixed run's compares go on at once beside it. An hour's compare
# in the week takes longer than the hour's script, so one at a time would hold
# the script up. Half the CPUs each: under `-m timelapse` the two weeks outlast
# the other three tests and then have the machine to themselves. In the gate,
# where every CPU has a worker of its own, the two-day run's few children only
# move the same work forward. Not divided by pytest-xdist's workers: `-n logical`
# starts one for each CPU, also when most have no test, and the share would be
# one.
_COMPARING = max(1, (os.process_cpu_count() or 1) // 2)


@pytest.mark.parametrize(
    ("days", "series"),
    [pytest.param(2, 12, id="2d-12-series"), pytest.param(7, 36, id="7d-36-series", marks=_LONG)],
)
def test_time_lapse(days: int, series: int) -> None:
    time_lapse(days, series)


@contextlib.contextmanager
def _short_diffs() -> Iterator[None]:
    """No `CI` in the environment, for this process and the children it forks.

    With it pytest explains a failed `==` by the whole diff, however long. For
    a time-lapse's lists that took 8 minutes and 69 MB, and a child past its
    wait would be reported as hanging, without a value. Without it the first
    difference is shown in seconds. Hypothesis draws the same examples: the
    profile `CI` chooses is loaded with tests/conftest.py, before any test.
    Options were comparing through a function that finds the first difference
    (at every assertion, and pytest's own explanation lost) or this."""
    with pytest.MonkeyPatch.context() as environment:
        environment.delenv("CI", raising=False)
        yield


@_short_diffs()
def time_lapse(days: int, series: int, lapse_type: type[TimeLapse] = TimeLapse) -> TimeLapse:
    """The fixed time-lapse and its final assertions; the lapse, closed.

    `lapse_type`: what drives the subject. tests/test_compactor.py runs the
    same script with the subject compacted by a Compactor
    (`_CompactorLapse`), so both are held to one scenario and one set of
    assertions, not two copies that drift.
    """
    # Simulated days of 15 s scrapes over a changing set of series (see
    # _hosts), a TTL of one day, 96 KiB segments (one about every two hours
    # at 12 series, a dozen within the TTL), a compaction after every roll,
    # a checkpoint every hour; a restart every day at a drawn hour, an
    # operator's drop every day after the first, a check added once.
    #
    # Why two days and 12 series by default: the gate's time (48 s in one process,
    # about 41 s with the compares in children, both in the gate on 10 CPUs). Python
    # writes a sample in some 15 µs per store and builds a `.col` for about
    # half as much again; the run writes ~100k samples to
    # each of two stores, and on top come the hourly window reads (each
    # through the read API on both stores, which decodes the blocks in the
    # window and scans the twin's `.seg`, and by a scan of the log, which
    # expands the `.col` it falls in), a whole read at every reopened copy
    # (about 4 s of them together with the window reads) and the restarts
    # (each a local start, which reads the hot tail, beside its full-read
    # oracle, which expands every `.col`, as every start did before local
    # recovery). Two days are two TTLs: the first fills the TTL, the second
    # runs retention in its steady state. The week over 36 series is the
    # opt-in long run: seven TTLs of steady state, three times the series
    # (several COL_BLOCK records each), six drops and seven restarts, for
    # what only shows over time (sizes creeping up, a drift between the two
    # stores). The Hypothesis variant below covers the irregular cases at a
    # smaller scale.
    hours = 24 * days
    # `latest` against a reopened copy every 6th hour here, every hour in
    # the long run and in the drawn variants: those are where it matters
    # (gaps leave a shard idle past its TTL, a disk limit deletes within
    # the TTL), and their logs are small; this one's are a day of data, and
    # an hourly reopen of it would cost CI about 30 s (TimeLapse).
    lapse = lapse_type(ttl=_DAY, segment_size=96 << 10, seed=7, reopen_every=6 if days == 2 else 1)
    rng = random.Random(7)
    reopen_at = {24 * day + rng.randrange(2, 24) for day in range(days)}
    # An operator's drop: a host still scraped, so it comes back new.
    drops = {24 * day + 6: 4 + day for day in range(1, days)}
    script = [
        Hour(
            _hosts(hour, series),
            drop=drops.get(hour),
            # A check that warms up from the hot tail, all before it `.col`.
            add_check=hour == 34,
            reopen=hour in reopen_at,
        )
        for hour in range(hours)
    ]
    # Every hour is compared in a child, beside the hours after it: a fork is
    # the stores as they were at the hour's end, and `ingest` has no second
    # thread a fork would lose (docs/adr/0072). The drawn runs below compare in
    # this process: Hypothesis tells one failure from another by its type and
    # the line that raised it, and every child's is raised from one line, so it
    # could shrink one failure into another. They also hold the coverage: what
    # a child reaches is not counted.
    # The wait only ends a hang: an hour's compare takes seconds.
    with Forked(limit=_COMPARING, wait_s=600) as forked:
        lapse.beside = forked
        _run(lapse, script)
    subject, twin = lapse.stores
    # Every mechanism was reached: rolls and compactions, retention by
    # TTL, TTL and operator drops, the check added, the restarts.
    audit = list(subject.audit())
    assert audit == list(twin.audit())
    assert sum(isinstance(e, SegmentCompactedEntry) for e in audit) > 20
    assert [len(e.labels) for e in audit if isinstance(e, OperatorDropEntry)] == [1] * len(drops)
    assert [e.count for e in audit if isinstance(e, TTLDropEntry)] == [series // 3]
    assert min(lapse.seen) < log_of(subject).segments()[0].start  # retention deleted
    assert lapse.reopens == days
    assert {n.check for n in lapse.receivers[0].sent} == {"hot", "flap"}

    # Bytes stay bounded once retention runs: no later day's largest log is
    # larger than a baseline day's, give or take two segments (sizes swing
    # by up to two `.seg` files: the hot tail grows until a roll and is
    # compacted then). Linear growth would exceed it by a day's data.
    # The baseline: in two days, the first (the only one there is); in
    # longer runs, the third, the first whose TTL window holds one steady
    # mix of series (the mix changes until hour 26, and a TTL later the
    # window still holds the leavers' data). The week's first day peaks at
    # some 0.5 MB, later days at 0.69-0.79 MB, flat from the third on.
    def peak(day: int) -> int:
        start = _EPOCH + day * _DAY
        return max(size for at, size in lapse.sizes if start <= at < start + _DAY)

    baseline = 0 if days == 2 else 2
    assert all(peak(day) <= peak(baseline) + 2 * (96 << 10) for day in range(baseline + 1, days))
    if days > 4:
        # And no creep within that: the last day peaks no higher than the
        # fourth, give or take one segment. Two segments a day, which the
        # bound above allows, would be a leak over weeks.
        assert peak(days - 1) <= peak(3) + (96 << 10)
    # And the compacted log is smaller than the one that keeps WAL.
    assert _wal_bytes(lapse.media[0]) < _wal_bytes(lapse.media[1]) / 2
    # The whole log reads the same in both forms, record for record.
    assert list(log_of(subject).replay(0)) == list(log_of(twin).replay(0))
    # Every restart was a local one held to the full read, and every hour
    # held the memory bound.
    assert lapse.full_reads == days + 1  # a restart a day, and the check added
    assert lapse.held_checked == hours
    lapse.verify()
    lapse.close()
    return lapse


def test_stores_compared_in_a_child_meet_the_same_calls(monkeypatch: pytest.MonkeyPatch) -> None:
    # Reads and writes reach the live stores in the order and with the windows
    # they do when the run compares in this process (_meet), and after the fork:
    # sent before it, a resend would refresh a store that answers stale while idle.
    calls: list[tuple[Any, ...]] = []

    def live(which: str, opener: Callable[..., TimeSeriesStore]) -> Callable[..., TimeSeriesStore]:
        """`opener`, its stores noting each call made on them, and on their logs."""

        def note(name: str, *args: Any) -> None:
            # A batch, and a hash, by its length: a `.col`'s hold the log's random ID.
            calls.append(
                (which, name, *(len(a) if isinstance(a, list | tuple | bytes) else a for a in args))
            )

        def opened(*args: Any, **kwargs: Any) -> TimeSeriesStore:
            store = opener(*args, **kwargs)
            notes[store] = note
            log = log_of(store)
            vars(log)["replay"] = spy(log.replay, functools.partial(note, "replay"))
            # Every public method, so that a call added to `_compare` alone is seen.
            for name in dir(TimeSeriesStore):
                if not name.startswith("_") and callable(getattr(TimeSeriesStore, name)):
                    vars(store)[name] = spy(getattr(store, name), functools.partial(note, name))
            return store

        return opened

    # `owed` is a property, which no store can have of its own.
    notes: dict[TimeSeriesStore, Callable[[str], None]] = {}
    real = TimeSeriesStore.owed

    def owed(store: TimeSeriesStore) -> Any:
        if store in notes:
            notes[store]("owed")
        return real.__get__(store)

    monkeypatch.setattr(TimeSeriesStore, "owed", property(owed))
    # The reopened copies and the full-read oracles come from other openers.
    for which in ("open_test_configured_store", "open_keeping_store"):
        monkeypatch.setitem(globals(), which, live(which, globals()[which]))

    class Noting(Forked):
        @override
        def check(self, name: str, body: Callable[[], None]) -> None:
            super().check(name, body)
            calls.append(("check", name))

    def met(beside: Forked | None) -> list[tuple[Any, ...]]:
        calls.clear()
        lapse = TimeLapse(ttl=2 * _HOUR, segment_size=16 << 10, seed=1, reopen_every=2)
        lapse.beside = beside
        hosts = (0, 1, 2)
        _run(
            lapse, [Hour(hosts), Hour(hosts, reopen=True), Hour(hosts, add_check=True), Hour(hosts)]
        )
        lapse.close()
        return list(calls)

    alone = met(None)
    with Noting(limit=2, wait_s=600) as forked:
        beside = met(forked)
    assert [call for call in beside if call[0] != "check"] == alone
    # The first call of an hour's compare, and of a restart's.
    first = [after[1] for call, after in itertools.pairwise(beside) if call[0] == "check"]
    assert first == ["owed"] * 6


@st.composite
def hours_drawn(draw: st.DrawFn) -> list[Hour]:
    """Eight hours over a pool of six hosts: who scrapes changes every hour (series
    appear, fall silent, come back), with gaps, drops, restarts, and a check
    added at a drawn hour."""
    hours = []
    added = draw(st.integers(1, 7))
    for i in range(8):
        start = draw(st.integers(0, 59))
        hours.append(
            Hour(
                tuple(sorted(draw(st.sets(st.integers(0, 5), max_size=6)))),
                gap=(start, start + draw(st.integers(0, 40))),
                drop=draw(st.none() | st.integers(0, 5)),
                add_check=i == added,
                reopen=draw(st.booleans()),
            )
        )
    return hours


# A disk limit, drawn mostly from 16-30 KB: with six hosts in eight hours only
# such a limit forces deletions within the TTL (60 KB and up never did, in a
# measurement), and the default fifteen examples should reach a forced
# deletion followed by a resend; a wider range keeps the rest drawn.
# Options were a uniform 16-120 KB (most examples then forced nothing) or
# this skew.
LIMITS = st.one_of(
    st.none(),
    st.integers(16_000, 30_000),
    st.integers(16_000, 30_000),
    st.integers(16_000, 120_000),
)


# The hot check's (debounce, resolve_debounce), each drawn from the fixed
# runs' data time or a count of 1 to 4 samples: every restart, compaction and
# deletion then also meets count windows, carried across restarts in the
# snapshot. A count of 1 is the same as no wait, so it is drawn as well.
_DEBOUNCE = st.one_of(st.sampled_from(HOT_DEBOUNCES), st.integers(1, 4).map(Samples))
DEBOUNCES = st.tuples(_DEBOUNCE, _DEBOUNCE)


@given(hours=hours_drawn(), limit=LIMITS, debounces=DEBOUNCES)
@settings(max_examples=15, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_time_lapse_drawn(
    hours: list[Hour], limit: int | None, debounces: tuple[Samples | Duration, Samples | Duration]
) -> None:
    # The time-lapse under drawn scripts: a TTL of two hours and 16 KiB
    # segments, so eight hours hold four TTLs and some thirty rolls; and a
    # disk limit, when drawn, small enough to force deletions within the
    # TTL (each a RetentionForced the twin must write alike). Fifteen examples
    # of eight hours keep it to a few seconds; the fixed run above is the
    # long one, and the long variant below draws more.
    drawn(hours, limit, debounces=debounces)


@_LONG
@given(hours=hours_drawn(), limit=LIMITS, debounces=DEBOUNCES)
@settings(max_examples=200, deadline=None, suppress_health_check=[HealthCheck.too_slow])
def test_time_lapse_drawn_long(
    hours: list[Hour], limit: int | None, debounces: tuple[Samples | Duration, Samples | Duration]
) -> None:
    # The same scripts, some 200 of them, for the nightly run (its time: _LONG).
    drawn(hours, limit, debounces=debounces)


@_short_diffs()
def drawn(
    hours: list[Hour],
    limit: int | None,
    lapse_type: type[TimeLapse] = TimeLapse,
    debounces: tuple[Debounce, Debounce] = HOT_DEBOUNCES,
) -> TimeLapse:
    """One drawn script on `lapse_type` (tests/test_compactor.py runs it through
    a Compactor), with the hot check's `debounces`; the lapse, closed."""
    lapse = lapse_type(
        ttl=2 * _HOUR, segment_size=16 << 10, max_disk_bytes=limit, seed=1, debounces=debounces
    )
    try:
        _run(lapse, hours)
        event("forced deletion, then a resend" if lapse.resent_after_forced else "no forced resend")
        subject, twin = lapse.stores
        assert list(subject.audit()) == list(twin.audit())
        assert list(log_of(subject).replay(0)) == list(log_of(twin).replay(0))
        restarts = sum(h.reopen for h in hours) + any(h.add_check for h in hours)
        assert lapse.full_reads == restarts
        assert lapse.held_checked == len(hours)
        lapse.verify()
    finally:
        lapse.close()
    return lapse


@pytest.mark.parametrize(
    "run",
    [lambda lapse: time_lapse(2, 12, lapse), lambda lapse: drawn([], None, lapse)],
    ids=["fixed", "drawn"],
)
def test_a_time_lapse_explains_a_failure_briefly_under_ci(
    monkeypatch: pytest.MonkeyPatch, run: Callable[[type[TimeLapse]], object]
) -> None:
    class Fails(TimeLapse):
        def __init__(self, **_: Any) -> None:
            assert list(range(1000)) == [-1]

    monkeypatch.setenv("CI", "true")
    with pytest.raises(AssertionError) as raised:
        run(Fails)
    assert "At index 0 diff: 0 != -1" in str(raised.value)
    assert len(str(raised.value).splitlines()) < 20
    assert os.environ["CI"] == "true"
