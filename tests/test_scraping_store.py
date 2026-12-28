"""Scraping clusters in the store: decided in the write path, replayed, recovered and checked
(docs/adr/0034).

The rule in one line: a scraping cluster gives checks one series and one
stream, the leader's; every leader change and every scrapers' config is a fact in the
log, so a restart, from any crash point and after any retention, leads every
cluster exactly as the live store did.
"""

import dataclasses
import functools
import struct
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any

import pytest

from bench.memlog import MemoryEventLog
from gregoreo.facts.domain import (
    DomainEvent,
    Labels,
    OutOfOrderSample,
    Projection,
    Sample,
    SampleAppended,
    ScrapersConfigApplied,
    ScrapingLeaderChanged,
    SeriesDefined,
    SeriesId,
)
from gregoreo.facts.domain.audit import ScrapersConfigEntry, ScrapingLeaderEntry
from gregoreo.facts.domain.checks import Alert, Check, Samples, SeriesPhaseChanged
from gregoreo.facts.domain.scraping import MissingClusterLabel, MissingReplicaLabel, ScrapersConfig
from gregoreo.facts.infrastructure import snapshot_codec
from gregoreo.facts.infrastructure.audit_log import AUDIT, AuditLog
from gregoreo.facts.infrastructure.event_log import Encoded, RecordType, decode_record
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.application.ports import EventLog
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests import medium_tools, restart_tools
from tests.delivering import Receiver, delivering
from tests.faults import for_each_failure
from tests.stores import (
    definitions,
    delete_oldest,
    locked_reader,
    log_of,
    open_disk_store,
    open_test_store,
    store_over,
    whole_records,
    with_log,
)

CPU = {"__name__": "cpu"}
SCRAPERS = ScrapersConfig()  # the defaults: gregoreo_cluster, __replica__, 30 s
LOG_ID = bytes(16)


def _sent(cluster: str, replica: str, **extra: str) -> dict[str, str]:
    """A sample's labels as a replica of a scraping cluster sends them."""
    return {**CPU, **extra, "gregoreo_cluster": cluster, "__replica__": replica}


def _stored(cluster: str, **extra: str) -> Labels:
    """The series the cluster's samples become: the replica label gone, the cluster kept."""
    return Labels.of({**CPU, **extra, "gregoreo_cluster": cluster})


def _open(
    m: MemoryMedium,
    scrapers: ScrapersConfig | None = SCRAPERS,
    checks: Iterable[Projection] = (),
    receiver: Receiver | None = None,
    *,
    segment_size: int = 1 << 20,
    log: Callable[..., EventLog[Encoded]] = LogWriter,
    clock: Callable[[], int] = lambda: 7,
) -> TimeSeriesStore:
    shard_log = log(m, segment_size, new_log_id=lambda: LOG_ID)
    try:
        return with_log(
            delivering(
                store_over(shard_log, list(checks), clock=clock, scrapers=scrapers),
                receiver,
                clock,
            ),
            shard_log,
        )
    except BaseException:
        shard_log.close()
        raise


def _logged(store: TimeSeriesStore, kind: type) -> list[Any]:
    return [r.event for r in log_of(store).replay(0) if isinstance(r.event, kind)]


def _leaders(store: TimeSeriesStore) -> dict[str, tuple[str, int]]:
    """Each cluster's leader and when it was last seen."""
    return restart_tools.snapshot_now(store).scraping_leaders


# --- the write path ----------------------------------------------------------------


def test_scraping_cluster_gives_one_series_and_one_stream() -> None:
    # ADR 0034's example: replicas 3 s apart, a scrape every 15 s. Without a
    # scrapers' config a check counting 3 samples would fire on a@0, b@3, a@15, from two
    # sources; with it, it fires on the leader's third scrape, at 30 s.
    receiver = restart_tools.Receiver()
    hot = Check("hot", CPU, 50.0, debounce=Samples(3))
    scrapes = sorted([(t, "a") for t in (0, 15, 30, 45)] + [(t + 3, "b") for t in (0, 15, 30)])
    with _open(MemoryMedium(), checks=[hot], receiver=receiver) as s:
        results = [
            s.append_batch([(_sent("prod-eu", r, instance="web-1"), t * 1_000, 99.0)])
            for t, r in scrapes
        ]
        assert [r.not_leader for r in results] == [(), (0,), (), (0,), (), (0,), ()]
        # Dropped, yet answered as accepted: not rejected, and nothing written.
        assert all(not r.rejected and not r.duplicates for r in results)
        assert [r.lsns[0] is None for r in results] == [r == "b" for _, r in scrapes]
        assert [d.labels for d in definitions(s)] == [_stored("prod-eu", instance="web-1")]
        [fired] = receiver.sent
        assert (fired.to_state, fired.timestamp) == (Alert.State.FIRING, 30_000)
        assert _logged(s, ScrapingLeaderChanged) == [ScrapingLeaderChanged("prod-eu", None, "a", 0)]


def test_change_and_its_samples_share_one_record() -> None:
    # Durable together or not at all: a change without its sample would
    # elect a replica nothing was accepted from, a sample without its
    # change would be a non-leader's in the log.
    m = MemoryMedium()
    with _open(m) as s:
        lsns = s.append_batch([(_sent("eu", "a"), 1_000, 1.0), (_sent("eu", "a"), 2_000, 2.0)]).lsns
    [segment] = medium_tools.segments(m)
    [record] = [r for r in whole_records(m, segment) if r[1] == RecordType.EVENTS]
    entries = list(decode_record(*record))
    # The change first, before the sample it lets in.
    assert [type(r.event) for r in entries] == [
        ScrapingLeaderChanged,
        SeriesDefined,
        SampleAppended,
        SampleAppended,
    ]
    assert [r.lsn for r in entries[2:]] == list(lsns)


def test_rejected_sample_elects_no_leader() -> None:
    # eu's series has a sample from a time of no scrapers' config; replica
    # a's first sample is older, so the registry refuses it: no leader, no event.
    m = MemoryMedium()
    with _open(m, scrapers=None) as s:
        s.append({**CPU, "gregoreo_cluster": "eu"}, 10, 1.0)
    with _open(m.crash()) as s:
        result = s.append_batch([(_sent("eu", "a"), 9, 1.0)])
        assert [type(e) for _, e in result.rejected] == [OutOfOrderSample]
        assert _leaders(s) == {}
        assert _logged(s, ScrapingLeaderChanged) == []


def test_a_refused_sample_takes_over_nothing() -> None:
    # A takeover whose sample the registry refuses is undone: the leader
    # stays. Series y got a sample at 30 with no scrapers' config, which
    # moved no last_seen; b's at 20 is past a's 10 + 1, but out of order on y.
    fast = ScrapersConfig(failover_timeout_ms=1)
    m = MemoryMedium()
    with _open(m, scrapers=fast) as s:
        s.append(_sent("eu", "a", host="x"), 10, 1.0)
    m = m.crash()
    with _open(m, scrapers=None) as s:
        s.append({**CPU, "host": "y", "gregoreo_cluster": "eu"}, 30, 1.0)
    m = m.crash()
    with _open(m, scrapers=fast) as s:
        result = s.append_batch([(_sent("eu", "b", host="y"), 20, 1.0)])
        assert [type(e) for _, e in result.rejected] == [OutOfOrderSample]
        assert _leaders(s) == {"eu": ("a", 10)}
        assert _logged(s, ScrapingLeaderChanged) == [ScrapingLeaderChanged("eu", None, "a", 10)]


def test_a_sample_with_one_of_the_two_labels_is_rejected() -> None:
    with _open(MemoryMedium()) as s:
        result = s.append_batch(
            [
                ({**CPU, "__replica__": "a"}, 1, 1.0),
                ({**CPU, "gregoreo_cluster": "eu"}, 1, 1.0),
                (CPU, 1, 1.0),  # neither: no scraping cluster's, passes as it is
            ]
        )
        assert [(i, type(e)) for i, e in result.rejected] == [
            (0, MissingClusterLabel),
            (1, MissingReplicaLabel),
        ]
        assert result.lsns[2] is not None
        assert _leaders(s) == {}


def test_a_non_leader_s_sample_is_no_refusal() -> None:
    with _open(MemoryMedium()) as s:
        s.append(_sent("eu", "a"), 1, 1.0)
        result = s.append_batch([(_sent("eu", "b"), 2, 1.0)])
    assert result.not_leader == (0,)
    assert result.lsns == (None,)
    assert result.rejected == ()


def test_a_check_decides_on_the_series_labels_not_on_the_sent_ones() -> None:
    # The replica label is not the series', so a check that asks for it observes
    # nothing. Shown the labels as sent when it decides, it would fire in the log, and
    # not when the sample is applied.
    store = _open(MemoryMedium(), checks=[Check("hot", {"__replica__": "a"}, threshold=0.0)])
    store.append_batch([(_sent("eu", "a"), 1, 1.0), (_sent("eu", "a"), 2, 1.0)])
    assert _logged(store, SeriesPhaseChanged) == []
    assert _logged(store, SampleAppended) == [
        SampleAppended(SeriesId(1), Sample(1, 1.0)),
        SampleAppended(SeriesId(1), Sample(2, 1.0)),
    ]
    assert store.quarantined == ()
    store.close()


def test_a_duplicate_elects_no_leader() -> None:
    # Replay never sees a duplicate, so live must not count one (docs/adr/0034).
    # A cluster's series written with no scrapers' config has no leader;
    # the same sample sent again by a replica, now with one, is a duplicate.
    m = MemoryMedium()
    with _open(m, scrapers=None) as s:
        s.append({**CPU, "gregoreo_cluster": "eu"}, 5, 1.0)
    with _open(m.crash()) as s:
        result = s.append_batch([(_sent("eu", "a"), 5, 1.0)])
        assert result.duplicates == (0,)
        assert _leaders(s) == {}
        assert _logged(s, ScrapingLeaderChanged) == []


def test_resending_a_batch_that_elected_changes_nothing() -> None:
    m = MemoryMedium()
    batch = [(_sent("eu", "a"), 1, 1.0), (_sent("eu", "b"), 2, 1.0), (_sent("us", "x"), 3, 1.0)]
    with _open(m) as s:
        first = s.append_batch(batch)
        table, files = _leaders(s), medium_tools.files(m)
        again = s.append_batch(batch)
        assert again.duplicates == (0, 2)
        assert again.not_leader == (1,)
        assert first.not_leader == (1,)
        assert _leaders(s) == table
        assert medium_tools.files(m) == files  # nothing written, the audit included
    with _open(m.crash()) as s:
        assert _leaders(s) == table


def test_a_takeover_by_a_duplicate_is_undone() -> None:
    # The duplicate that would take over: eu's series y gets a sample with
    # no scrapers' config, so it moves no last_seen; b sends that same sample, past
    # the timeout, once the config is back.
    m = MemoryMedium()
    fast = ScrapersConfig(failover_timeout_ms=5)
    with _open(m, scrapers=fast) as s:
        s.append(_sent("eu", "a", host="x"), 10, 1.0)
    m = m.crash()
    with _open(m, scrapers=None) as s:
        s.append({**CPU, "host": "y", "gregoreo_cluster": "eu"}, 100, 1.0)
    m = m.crash()
    with _open(m, scrapers=fast) as s:
        result = s.append_batch([(_sent("eu", "b", host="y"), 100, 1.0)])
        assert result.duplicates == (0,)
        assert _leaders(s) == {"eu": ("a", 10)}
    with _open(m.crash(), scrapers=fast) as s:
        assert _leaders(s) == {"eu": ("a", 10)}


def test_failover_in_one_cluster_leaves_the_other_alone() -> None:
    with _open(MemoryMedium(), scrapers=ScrapersConfig(failover_timeout_ms=10)) as s:
        s.append_batch([(_sent("eu", "a"), 1, 1.0), (_sent("us", "x"), 1, 1.0)])
        # eu's a goes silent; us's x keeps sending.
        for t in range(2, 30):
            s.append_batch([(_sent("eu", "b"), t, 1.0), (_sent("us", "x"), t, 1.0)])
        assert _leaders(s) == {"eu": ("b", 29), "us": ("x", 29)}
        assert _logged(s, ScrapingLeaderChanged) == [
            ScrapingLeaderChanged("eu", None, "a", 1),
            ScrapingLeaderChanged("us", None, "x", 1),
            ScrapingLeaderChanged("eu", "a", "b", 12),  # 12 > 1 + 10, strictly
        ]


def test_no_scrapers_config_lets_both_labels_through() -> None:
    with _open(MemoryMedium(), scrapers=None) as s:
        s.append(_sent("eu", "a"), 1, 1.0)
        s.append(_sent("eu", "b"), 1, 1.0)
        assert len(definitions(s)) == 2  # two series: the config is what merges them
        assert _leaders(s) == {}
        assert _logged(s, ScrapersConfigApplied) == []  # off, as an empty log: nothing to record


# --- the scrapers' config, a fact in the log -----------------------------------------


def test_scrapers_config_change_is_recorded_and_replay_uses_the_old_one() -> None:
    m = MemoryMedium()
    with _open(m) as s:
        s.append(_sent("eu", "a"), 1_000, 1.0)
        s.append(_sent("eu", "a"), 5_000, 1.0)
    other = ScrapersConfig(cluster_label="pair")
    m = m.crash()
    with _open(m, scrapers=other) as s:
        assert [e.config for e in _logged(s, ScrapersConfigApplied)] == [SCRAPERS, other]
        # Replayed with the label in force then: a's newest sample, at 5 s,
        # carries gregoreo_cluster, which `pair` would not have found.
        assert _leaders(s) == {"eu": ("a", 5_000)}
        assert restart_tools.snapshot_now(s).scrapers_config == other
        assert [e.applied.config for e in s.audit() if isinstance(e, ScrapersConfigEntry)] == [
            SCRAPERS,
            other,
        ]
    m = m.crash()
    with _open(m, scrapers=other) as s:
        assert len(_logged(s, ScrapersConfigApplied)) == 2  # the same again: nothing new
    with _open(m.crash(), scrapers=None) as s:
        assert [e.config for e in _logged(s, ScrapersConfigApplied)] == [SCRAPERS, other, None]
        assert _leaders(s) == {"eu": ("a", 5_000)}  # kept while off (ADR 0034)


def test_scrapers_config_applied_carries_the_clock() -> None:
    with _open(MemoryMedium(), clock=lambda: 1_234) as s:
        [applied] = _logged(s, ScrapersConfigApplied)
    assert applied == ScrapersConfigApplied(SCRAPERS, 1_234)


def test_a_snapshot_holds_the_leaders_and_the_config() -> None:
    # Both fields default to "no scrapers' config, no leaders": a snapshot the store left
    # them out of would say so silently. Restarting from the newest snapshot
    # alone (the older segments gone) must lead as before.
    m = MemoryMedium()
    with _open(m, segment_size=32) as s:
        s.append_batch([(_sent("eu", "a"), 1_000, 1.0), (_sent("us", "x"), 1_000, 1.0)])
        s.append(_sent("eu", "a"), 2_000, 1.0)
        table, config = restart_tools.leaders(s)
    m = m.crash()
    *older, newest = medium_tools.segments(m)
    assert older
    held = medium_tools.snapshot_of(m, newest)
    assert (
        (held.scraping_leaders, held.scrapers_config)
        == (table, config)
        == (
            {"eu": ("a", 2_000), "us": ("x", 1_000)},
            SCRAPERS,
        )
    )
    # Deleted as retention deletes them, each a fact first: a segment gone
    # without one is a log recovery refuses.
    log = LogWriter(m, 32, new_log_id=lambda: LOG_ID)
    list(log.recover()[1])
    log.finish_recovery()
    while len(log.segments()) > 1:
        delete_oldest(log)
    log.close()
    assert medium_tools.segments(m) == [newest]
    with _open(m, segment_size=32) as s:
        assert restart_tools.leaders(s) == (table, config)
        assert _logged(s, ScrapingLeaderChanged) == []  # nothing left to replay them from


# --- recovery ---------------------------------------------------------------------

# eu: a elected, b dropped, a's silence ends with b taking over at 40.
# us: x elected, y dropped, then y takes over at 80. One batch per step.
_FAILOVER = [
    [("eu", "a", 1)],
    [("eu", "b", 2), ("us", "x", 2)],
    [("eu", "a", 3)],
    [("us", "y", 4)],
    [("eu", "b", 40)],
    [("eu", "a", 41), ("us", "x", 41)],
    [("us", "y", 80)],
]
_FAST = ScrapersConfig(failover_timeout_ms=30)


def _failover(m: MemoryMedium, tables: list[Any], written: list[Any]) -> None:
    with _open(m, scrapers=_FAST, segment_size=64) as s:
        tables.append(_leaders(s))
        written.append(0)
        for batch in _FAILOVER:
            result = s.append_batch([(_sent(c, r, host="web"), t, float(t)) for c, r, t in batch])
            tables.append(_leaders(s))
            written.append(written[-1] + sum(lsn is not None for lsn in result.lsns))


def test_recovery_gives_the_same_leaders_from_any_crash_point() -> None:
    tables: list[Any] = []
    written: list[Any] = []
    _failover(MemoryMedium(), tables, written)
    assert tables[-1] == {"eu": ("b", 40), "us": ("y", 80)}

    def check(m: MemoryMedium) -> None:
        with _open(m, scrapers=_FAST, segment_size=64) as s:
            count = len(_logged(s, SampleAppended))
            assert count in written
            # The table of the uncrashed run after the last durable batch
            # (a batch of dropped samples only writes nothing and changes
            # nothing, so the first index with that count is as good).
            assert _leaders(s) == tables[written.index(count)]
            table = _leaders(s)
        with _open(m.crash(), scrapers=_FAST, segment_size=64) as s:
            assert _leaders(s) == table  # and a second restart agrees

    assert for_each_failure(lambda m: _failover(m, [], []), check) > 10


# --- the audit: a leader change with its cause (docs/adr/0031) --------------------


def _bits(value: float) -> bytes:
    """A value as the audit keeps it: bit for bit. Dataclass `==` is False for NaN."""
    return struct.pack("<d", value)


def _scraping_entries(
    store: TimeSeriesStore,
) -> list[tuple[int, ScrapingLeaderChanged, Labels, bytes]]:
    """The audit's scraping leader entries, comparable with NaN: LSN, change, labels, value bits."""
    return [
        (e.lsn, e.change, e.sample.labels, _bits(e.sample.value))
        for e in store.audit()
        if isinstance(e, ScrapingLeaderEntry)
    ]


def test_an_election_and_a_takeover_are_audited_with_their_sample() -> None:
    with _open(MemoryMedium(), scrapers=_FAST) as s:
        for batch in _FAILOVER:
            s.append_batch([(_sent(c, r, host="web"), t, float(t)) for c, r, t in batch])
        entries = [e for e in s.audit() if isinstance(e, ScrapingLeaderEntry)]
        assert [e.change for e in entries] == [
            ScrapingLeaderChanged("eu", None, "a", 1),
            ScrapingLeaderChanged("us", None, "x", 2),
            ScrapingLeaderChanged("eu", "a", "b", 40),
            ScrapingLeaderChanged("us", "x", "y", 80),
        ]
        for e in entries:
            assert e.sample.labels == _stored(e.change.cluster, host="web")
            assert e.sample.value == float(e.change.at)
    # Two clusters changing in one batch: each change gets
    # the sample at its own index, never a neighbour's. A rejected sample
    # first shifts the indices, so an off-by-one would show too.
    with _open(MemoryMedium(), scrapers=_FAST) as s:
        s.append_batch([(_sent("eu", "a"), 1, 1.5), (_sent("us", "x"), 1, 2.5)])
        s.append_batch(
            [
                ({**CPU, "__replica__": "z"}, 100, 9.0),  # rejected: no cluster label
                (_sent("eu", "b"), 100, 3.5),
                (_sent("us", "y"), 100, 4.5),
            ]
        )
        held = [(change, labels, bits) for _, change, labels, bits in _scraping_entries(s)]
    assert held == [
        (ScrapingLeaderChanged("eu", None, "a", 1), _stored("eu"), _bits(1.5)),
        (ScrapingLeaderChanged("us", None, "x", 1), _stored("us"), _bits(2.5)),
        (ScrapingLeaderChanged("eu", "a", "b", 100), _stored("eu"), _bits(3.5)),
        (ScrapingLeaderChanged("us", "x", "y", 100), _stored("us"), _bits(4.5)),
    ]


def test_a_batch_is_audited_before_the_roll_that_may_delete() -> None:
    # Retention audits each deletion before it makes it, and an entry below the audit's last
    # LSN is never written: a leader change audited after the roll of its own batch would be
    # missing for good. Every batch here is from the other replica, so each changes the
    # leader, and rolls; from the third on, a segment is past the TTL.
    now = 0
    m = MemoryMedium()
    changes = [
        ScrapingLeaderChanged("eu", previous, leader, at)
        for previous, leader, at in [
            (None, "a", 60),
            ("a", "b", 120),
            ("b", "a", 180),
            ("a", "b", 240),
            ("b", "a", 300),
            ("a", "b", 360),
        ]
    ]
    with open_test_store(
        m,
        clock=lambda: now,
        segment_size=1,
        retention=Retention(ttl_ms=100),
        scrapers=ScrapersConfig(failover_timeout_ms=10),
    ) as s:
        for change in changes:
            now = change.at
            s.append(_sent("eu", change.leader), now, 1.0)
        assert _logged(s, ScrapingLeaderChanged) != changes  # the log forgot the first ones
        assert [change for _, change, _, _ in _scraping_entries(s)] == changes


def test_a_nan_sample_that_elects_is_audited_with_its_bits() -> None:
    # The staleness marker: a NaN with a payload, which a transition never
    # takes as its cause, but which can elect a leader.
    [stale] = struct.unpack("<d", struct.pack("<Q", 0x7FF0000000000002))
    with _open(MemoryMedium()) as s:
        s.append(_sent("eu", "a"), 1, stale)
        [(_, change, labels, bits)] = _scraping_entries(s)
    assert change == ScrapingLeaderChanged("eu", None, "a", 1)
    assert labels == _stored("eu")
    assert bits == struct.pack("<Q", 0x7FF0000000000002)


def test_the_audit_caught_up_after_any_crash_equals_the_live_one() -> None:
    # ADR 0031: a crash between the WAL write and the audit write makes no
    # difference. _FAILOVER has a change whose sample defines its series
    # (each cluster's first: SeriesDefined between the change and the
    # sample) and one whose sample doesn't (b taking eu).
    m = MemoryMedium()
    _failover(m, [], [])
    with _open(m.crash(), scrapers=_FAST, segment_size=64) as s:
        live = _scraping_entries(s)
    assert len(live) == 4

    def check(m: MemoryMedium) -> None:
        with _open(m, scrapers=_FAST, segment_size=64) as s:
            end = max(r.lsn for r in log_of(s).replay(0))
            caught_up = _scraping_entries(s)
        assert caught_up == [e for e in live if e[0] <= end]
        with _open(m.crash(), scrapers=_FAST, segment_size=64) as s:
            assert _scraping_entries(s) == caught_up  # and a second restart agrees

    assert for_each_failure(lambda m: _failover(m, [], []), check) > 10


# Two clusters change leader in one record, twice: elections, then takeovers.
_TWO_CHANGES = [
    [("eu", "a", 1), ("us", "x", 1)],
    [("eu", "b", 100), ("us", "y", 100)],
]


def _two_changes(m: MemoryMedium) -> None:
    with _open(m, scrapers=_FAST, segment_size=64) as s:
        for batch in _TWO_CHANGES:
            s.append_batch([(_sent(c, r, host="web"), t, float(t)) for c, r, t in batch])


def test_two_changes_in_one_record_are_caught_up_as_live() -> None:
    # Each record holds two changes, each with the sample at its own index;
    # a crash between the WAL write and the audit write must be caught up
    # to the same entries (ADR 0031) at every point, segment cuts included.
    m = MemoryMedium()
    _two_changes(m)
    with _open(m.crash(), scrapers=_FAST, segment_size=64) as s:
        live = _scraping_entries(s)
    assert len(live) == 4

    def check(m: MemoryMedium) -> None:
        with _open(m, scrapers=_FAST, segment_size=64) as s:
            end = max(r.lsn for r in log_of(s).replay(0))
            caught_up = _scraping_entries(s)
        assert caught_up == [e for e in live if e[0] <= end]

    assert for_each_failure(_two_changes, check) > 10


def _with_change(change: ScrapingLeaderChanged) -> MemoryMedium:
    """A log where a leads eu, then holds `change`, written as the store never would."""
    m = MemoryMedium()
    # The log held here, not read back from the store: the store holds it
    # without its encoding (its port, Log), and this writes past the store.
    shard_log = LogWriter(m, 1 << 20, new_log_id=lambda: LOG_ID)
    with with_log(TimeSeriesStore(shard_log, clock=lambda: 7, scrapers=SCRAPERS), shard_log) as s:
        s.append(_sent("eu", "a"), 1, 1.0)
        list(shard_log.append_encoded([shard_log.encode([change])]))
    return m.crash()


@pytest.mark.parametrize(
    "change",
    [
        ScrapingLeaderChanged("eu", "c", "b", 2),  # eu is led by a
        ScrapingLeaderChanged("eu", None, "b", 2),  # a fresh election, eu has a leader
        ScrapingLeaderChanged("us", "a", "b", 2),  # us has no leader at all
    ],
)
def test_previous_is_not_the_leader(change: ScrapingLeaderChanged) -> None:
    restart_tools.refuses(_with_change(change), "replaces .*, but the leader is", opener=_open)


def test_change_to_the_same_leader() -> None:
    # previous=None while a leads eu, to a again: no change at all.
    restart_tools.refuses(
        _with_change(ScrapingLeaderChanged("eu", None, "a", 2)),
        "to 'a', which leads it already",
        opener=_open,
    )


def _raw_lsn(m: MemoryMedium, change: ScrapingLeaderChanged) -> int:
    """The LSN at which the log's records hold `change`, read without recovery."""
    [lsn] = [
        r.lsn
        for name in medium_tools.segments(m)
        for record in whole_records(m, name)
        if record[1] == RecordType.EVENTS
        for r in decode_record(*record)
        if r.event == change
    ]
    return lsn


def _audited_to(m: MemoryMedium) -> int:
    # From the audit itself: the log around it is refused before it could answer.
    audit = AuditLog(m.open(AUDIT))
    try:
        audit.recover(LOG_ID)
        return audit.last
    finally:
        audit.close()


def test_a_change_without_its_sample_in_the_log_refuses_to_open() -> None:
    # The store writes a change in the record of the sample that caused it,
    # so one without it is damage. _with_change's last write reached the log
    # but not the audit: the catch-up would meet the change and find no
    # sample. The log refuses it before the store acts on any of it.
    change = ScrapingLeaderChanged("eu", "a", "b", 2)
    m = _with_change(change)
    lsn = _raw_lsn(m, change)
    assert _audited_to(m) < lsn  # the audit lags: the change is the catch-up's
    restart_tools.refuses(
        m, f"a scraping leader change at LSN {lsn} without its sample", opener=_open
    )


def _change_then(
    change: ScrapingLeaderChanged,
    after: Callable[[SeriesId, SeriesId], tuple[list[DomainEvent], ...]],
) -> MemoryMedium:
    """A leads eu, then a record of `change` and the first list `after(series, unused)`
    gives, then a record of each of the rest: written as the store never would.
    `series` is eu's series ID, `unused` one no series has."""
    m = MemoryMedium()
    shard_log = LogWriter(m, 1 << 20, new_log_id=lambda: LOG_ID)  # held, as in _with_change
    with with_log(TimeSeriesStore(shard_log, clock=lambda: 7, scrapers=SCRAPERS), shard_log) as s:
        s.append(_sent("eu", "a"), 1, 1.0)
        [(series, _, _)] = s.latest({})
        first, *rest = after(series, SeriesId(series + 1))
        # One write per record: a write of several is one record (group commit).
        for events in [[change, *first], *rest]:
            list(shard_log.append_encoded([shard_log.encode(events)]))
    return m.crash()


@pytest.mark.parametrize(
    "after",
    [
        # Its sample in the next record: replay alone would take it as the cause.
        lambda series, _: ([], [SampleAppended(series, Sample(3, 1.0))]),
        # A definition, but no sample of it.
        lambda _, unused: ([SeriesDefined(unused, _stored("eu", host="y"))],),
        # Another change between it and its sample.
        lambda series, _: (
            [ScrapingLeaderChanged("us", None, "x", 2), SampleAppended(series, Sample(3, 1.0))],
        ),
    ],
    ids=["sample-in-next-record", "definition-alone", "another-change-between"],
)
def test_a_change_not_followed_by_its_sample_in_its_record_is_refused(
    after: Callable[[SeriesId, SeriesId], tuple[list[DomainEvent], ...]],
) -> None:
    change = ScrapingLeaderChanged("eu", "a", "b", 2)
    m = _change_then(change, after)
    restart_tools.refuses(
        m, f"a scraping leader change at LSN {_raw_lsn(m, change)} without its sample", opener=_open
    )


def _rolled() -> MemoryMedium:
    m = MemoryMedium()
    with _open(m, segment_size=32) as s:
        for t in (1, 2, 3):
            s.append(_sent("eu", "a"), t, 1.0)
    m = m.crash()
    assert len(medium_tools.segments(m)) > 2
    return m


def _damage_newest_snapshot(m: MemoryMedium, **change: Any) -> None:
    """Rewrite the newest segment's snapshot with `change`, at the same size: the
    records after it keep their LSNs, and no later segment hashes it."""
    name = medium_tools.segments(m)[-1]
    held = medium_tools.snapshot_of(m, name)
    payloads = iter(snapshot_codec.encode(dataclasses.replace(held, **change)))
    entries = m.content(name)
    for i, (lsn, rtype, payload) in enumerate(whole_records(m, name)):
        if rtype == RecordType.SNAPSHOT:
            new = next(payloads)
            assert len(new) == len(payload)
            entries[i] = (lsn, rtype, new)
    m.replace(name, entries, medium_tools.segment_start(name))


def test_snapshot_leaders_disagree_with_replay() -> None:
    m = _rolled()
    _damage_newest_snapshot(m, scraping_leaders={"eu": ("b", 3)})
    restart_tools.refuses(
        m, "the scraping leaders in segment .* disagree", opener=_open, segment_size=32
    )


def test_snapshot_scrapers_config_disagrees_with_replay() -> None:
    m = _rolled()
    _damage_newest_snapshot(m, scrapers_config=ScrapersConfig(failover_timeout_ms=31_000))
    restart_tools.refuses(
        m, "the scrapers' config in segment .* disagrees", opener=_open, segment_size=32
    )


@pytest.mark.parametrize("full_read", [True, False])
def test_the_first_snapshot_is_the_first_replayed_segment_s(*, full_read: bool) -> None:
    # The oldest retained segment's with the full read; the newest closed
    # one's (the hot tail's first) in a local start.
    m = _rolled()
    names = medium_tools.segments(m)
    assert len(names) > 2
    log = LogWriter(m, 32, new_log_id=lambda: LOG_ID, new_reader=locked_reader(full_read=full_read))
    log.recover()
    assert log.first_snapshot() == medium_tools.snapshot_of(m, names[0] if full_read else names[-2])
    log.close()


# --- other logs and the composition roots ----------------------------------------


def test_a_store_on_disk_restores_its_leaders_after_a_restart(tmp_path: Path) -> None:
    path = tmp_path / "data"
    with open_disk_store(path, scrapers=_FAST) as s:
        s.append(_sent("eu", "a"), 1, 1.0)
        s.append(_sent("eu", "b"), 40, 1.0)
        table = _leaders(s)
    with open_disk_store(path, scrapers=_FAST) as s:
        assert _leaders(s) == table == {"eu": ("b", 40)}
        assert restart_tools.snapshot_now(s).scrapers_config == _FAST


def test_the_memory_root_passes_scrapers_on() -> None:
    with open_test_store(MemoryMedium(), scrapers=_FAST) as s:
        s.append(_sent("eu", "a"), 1, 1.0)
        assert _leaders(s) == {"eu": ("a", 1)}


def test_the_bench_log_takes_a_scrapers_config() -> None:
    log = MemoryEventLog()  # keeps no snapshot: its first_snapshot returns None
    with with_log(TimeSeriesStore(log, scrapers=_FAST), log) as s:
        assert s.append_batch(
            [(_sent("eu", "a"), 1, 1.0), (_sent("eu", "b"), 2, 1.0)]
        ).not_leader == (1,)


@pytest.mark.parametrize("full_read", [True, False])
def test_a_first_replayed_segment_without_a_whole_snapshot_is_refused_before_seeding(
    *,
    full_read: bool,
) -> None:
    # The leaders are seeded from it, so it is read before any event: the
    # oldest with the full read, the newest closed one in a local start.
    m = _rolled()
    names = medium_tools.segments(m)
    first = names[0] if full_read else names[-2]
    m.replace(first, m.content(first)[:1], medium_tools.segment_start(first))  # the header alone
    log = functools.partial(LogWriter, new_reader=locked_reader(full_read=full_read))
    match = f"segment {medium_tools.segment_start(first)} has no complete snapshot"
    restart_tools.refuses(m, match, opener=functools.partial(_open, log=log))


def test_the_first_snapshot_is_known_only_once_recovered() -> None:
    with pytest.raises(RuntimeError, match="recover first"):
        LogWriter(MemoryMedium()).first_snapshot()


# --- an empty replica label (docs/adr/0037; as sent: tests/test_refusal_answers.py) ----------


def test_an_empty_scraper_label_from_the_api_is_refused_before_scraping_leaders() -> None:
    # The direct API skips the decoders; the store's guard refuses the
    # sample before the scraping leaders decide, so it elects nothing and needs no undo.
    with _open(MemoryMedium()) as s:
        result = s.append_batch([(_sent("eu", ""), 1, 1.0), (_sent("", "a"), 1, 1.0)])
        assert [(i, str(e)) for i, e in result.rejected] == [
            (0, "label '__replica__' has an empty value"),
            (1, "label 'gregoreo_cluster' has an empty value"),
        ]
        assert _leaders(s) == {}
        assert _logged(s, ScrapingLeaderChanged) == []
