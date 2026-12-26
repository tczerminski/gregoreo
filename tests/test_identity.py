"""A check's identity, the config that was applied, and what a change sends (docs/adr/0026).

A changed check is a new check: its old identity (name@content hash) goes,
a new one comes. `ConfigApplied` records every change of the set of
identities, and its LSN is where the store closes all alerts of each
identity that went (one CheckRemoved) and announces those of identities
that came. Receivers are
never left with an alert nobody will resolve.
"""

from typing import Any

import pytest

from gregoreo.facts.domain import (
    ConfigApplied,
    Delivered,
    Delivery,
    Labels,
    Receipt,
    Recorded,
    SampleAppended,
    SeriesId,
)
from gregoreo.facts.domain.checks import (
    Alert,
    AlertTransition,
    Cause,
    Check,
    CheckRemoved,
    Duration,
    Notification,
    Samples,
    SeriesPhase,
)
from gregoreo.facts.domain.checks.definition import CheckDefined
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.facts.domain.open_alerts import OpenAlerts
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.wal import MAX_PAYLOAD_SIZE
from gregoreo.ingest import open_memory_store
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests.delivering import delivering
from tests.faults import for_each_failure
from tests.stores import holds

OK, FIRING = Alert.State.OK, Alert.State.FIRING
CPU = {"__name__": "cpu"}
MEM = {"__name__": "mem"}
ONCALL = Receipt("alice", "slack", "#oncall")
REMOVED = "removed"


class RecordingReceiver:
    """Records what it sends, to on-call; fails while `down` is set.

    With a receipt: a removed check is closed for whoever was told, and
    the Delivered records are how the store knows who was.
    """

    def __init__(self, *, down: bool = False) -> None:
        self.down = down
        self.sent: list[Notification] = []

    def notify(self, notification: Notification) -> list[Receipt]:
        if self.down:
            raise RuntimeError("receiver is down")
        self.sent.append(notification)
        return [ONCALL]


def cpu_high(threshold: float = 0.9) -> Check:
    return Check("cpu_high", CPU, threshold=threshold)


def mem_high() -> Check:
    return Check("mem_high", MEM, threshold=0.9)


def events(m: MemoryMedium) -> list[Recorded]:
    """Every event a restart would read (no store may be open on `m`)."""
    log = LogWriter(m)
    try:
        return list(log.recover()[1])
    finally:
        log.close()


def event_at(m: MemoryMedium, lsn: int) -> object:
    [event] = [r.event for r in events(m) if r.lsn == lsn]
    return event


def configs(m: MemoryMedium) -> list[Recorded[ConfigApplied]]:
    return [r for r in events(m) if holds(r, ConfigApplied)]


def what(n: Notification) -> tuple[Any, ...]:
    if isinstance(n, CheckRemoved):
        return (n.check, REMOVED)
    return (n.check, n.from_state, n.to_state)


def test_removing_a_check_closes_all_its_alerts_once() -> None:
    m = MemoryMedium()
    with delivering(open_memory_store(m, [cpu_high()]), RecordingReceiver()) as s:
        s.append(CPU, 1, 1.0)
        s.append({"__name__": "cpu", "host": "b"}, 1, 1.0)  # two series firing
    m = m.crash()
    n = RecordingReceiver()
    with delivering(open_memory_store(m, []), n):
        pass
    # One closing for the check, naming no series: "close all of cpu_high@v".
    [applied] = configs(m)[1:]
    assert n.sent == [CheckRemoved("cpu_high", cpu_high().version, applied.lsn)]


def test_changing_a_check_closes_the_old_identity_and_announces_the_new() -> None:
    m = MemoryMedium()
    with delivering(open_memory_store(m, [cpu_high(0.9)]), RecordingReceiver()) as s:
        s.append(CPU, 1, 1.0)
    n = RecordingReceiver()
    with delivering(open_memory_store(m, [cpu_high(0.8)]), n):
        pass
    old, new = n.sent
    assert old == CheckRemoved("cpu_high", cpu_high(0.9).version, configs(m)[1].lsn)
    assert isinstance(new, AlertTransition)
    assert what(new) == ("cpu_high", OK, FIRING)
    assert new.lsn == old.lsn
    assert new.version == cpu_high(0.8).version != old.version
    assert new.timestamp == 1  # the newest sample of the series: when the config met the data
    assert new.value is None  # no sample decided it, the config did


def test_changed_check_that_is_ok_now_only_closes() -> None:
    m = MemoryMedium()
    with delivering(open_memory_store(m, [cpu_high(0.9)]), RecordingReceiver()) as s:
        s.append(CPU, 1, 1.0)
    n = RecordingReceiver()
    with delivering(open_memory_store(m, [cpu_high(1.5)]), n):
        pass
    [t] = n.sent
    assert (what(t), t.version) == (("cpu_high", REMOVED), cpu_high(0.9).version)


def test_unchanged_checks_write_no_config_applied_and_send_nothing() -> None:
    m = MemoryMedium()
    with delivering(open_memory_store(m, [cpu_high(), mem_high()]), RecordingReceiver()) as s:
        s.append(CPU, 1, 1.0)
    n = RecordingReceiver()
    # Another order, other objects: the same identities.
    with delivering(open_memory_store(m, [mem_high(), cpu_high()]), n):
        pass
    assert n.sent == []
    assert len(configs(m)) == 1


def _removed_while_down() -> tuple[MemoryMedium, int, tuple[Notification, ...]]:
    """cpu_high fires while the receiver is down, then is removed: all owed.

    Returns the medium, the LSN of the sample and what the removing start owed.
    """
    m = MemoryMedium()
    with delivering(open_memory_store(m, [cpu_high()]), RecordingReceiver(down=True)) as s:
        fired = s.append(CPU, 1, 1.0)
    with delivering(open_memory_store(m, []), RecordingReceiver(down=True)) as s:
        owed = s.owed
    assert fired is not None
    return m, fired, owed


def test_a_closing_supersedes_what_the_removed_check_owed() -> None:
    m, fired, _ = _removed_while_down()
    n = RecordingReceiver()
    # Back again: replay rebuilds what the check owed when it was removed,
    # but its closing supersedes every earlier decision of the identity (one
    # closing for the whole check; receivers tolerate a resolve without a
    # trigger), the same whether the restart replays or starts from a
    # snapshot (docs/adr/0027). The re-added check announces afresh.
    with delivering(open_memory_store(m, [cpu_high()]), n):
        pass
    removed, added = [r.lsn for r in configs(m)][1:]
    assert fired < removed
    assert [(what(t), t.lsn) for t in n.sent] == [
        (("cpu_high", REMOVED), removed),
        (("cpu_high", OK, FIRING), added),
    ]


def test_a_historical_closing_is_the_same_whatever_is_configured_now() -> None:
    # Closings depend on the log's identity sets alone: replayed under any
    # config, the removal at L1 is the closing the live run owed.
    for now in ([cpu_high()], [], [mem_high()], [cpu_high(0.8)]):
        m, _, live = _removed_while_down()
        [closing] = [t for t in live if isinstance(t, CheckRemoved)]
        with delivering(open_memory_store(m, now), RecordingReceiver(down=True)) as s:
            replayed = [t for t in s.owed if isinstance(t, CheckRemoved)]
        assert replayed[0] == closing, now


def test_a_removed_check_is_closed_even_with_its_resolve_owed() -> None:
    m = MemoryMedium()
    n = RecordingReceiver()
    with delivering(open_memory_store(m, [cpu_high()]), n) as s:
        s.append(CPU, 1, 1.0)
        n.down = True
        s.append(CPU, 2, 0.1)  # resolved, but owed; lost with the check
    n = RecordingReceiver()
    with delivering(open_memory_store(m, []), n):
        pass
    [t] = n.sent
    assert what(t) == ("cpu_high", REMOVED)
    assert isinstance(event_at(m, t.lsn), ConfigApplied)


def test_a_removed_check_is_closed_even_if_nothing_is_known_to_be_open() -> None:
    # Receivers tolerate a resolve without a trigger: the store can't know
    # what a gone check had open, so it always says "close all of it".
    m = MemoryMedium()
    with delivering(open_memory_store(m, [cpu_high()]), RecordingReceiver()) as s:
        s.append(CPU, 1, 0.1)  # never fired
    n = RecordingReceiver()
    with delivering(open_memory_store(m, []), n):
        pass
    assert [what(t) for t in n.sent] == [("cpu_high", REMOVED)]


def test_a_check_that_came_and_went_is_closed_once_per_identity() -> None:
    m = MemoryMedium()
    with delivering(open_memory_store(m, [cpu_high()]), RecordingReceiver()) as s:
        s.append(CPU, 1, 1.0)
    with delivering(open_memory_store(m, [mem_high()]), RecordingReceiver()):
        pass  # cpu_high closed
    with delivering(open_memory_store(m, [mem_high(), cpu_high(0.8)]), RecordingReceiver()):
        pass  # announced
    n = RecordingReceiver()
    with delivering(open_memory_store(m, []), n):
        pass
    last = configs(m)[-1].lsn
    assert n.sent == [
        CheckRemoved("cpu_high", cpu_high(0.8).version, last),
        CheckRemoved("mem_high", mem_high().version, last),
    ]


def test_a_closing_is_recorded_as_a_delivery_with_no_group() -> None:
    m = MemoryMedium()
    with delivering(open_memory_store(m, [cpu_high()]), RecordingReceiver()) as s:
        s.append(CPU, 1, 1.0)
    with delivering(open_memory_store(m, [], clock=lambda: 7), RecordingReceiver(), lambda: 7):
        pass
    removed = configs(m)[-1].lsn
    *_, last = [r.event for r in events(m) if isinstance(r.event, Delivered)]
    # Deduplicated by (check, version, no group, lsn), like an alert's decision.
    name = NotificationName("cpu_high", cpu_high().version, None, removed)
    assert last == Delivered((Delivery(name, OK, 7, (Receipt("alice", "slack", "#oncall"),)),))


def test_config_applied_records_the_sha() -> None:
    m = MemoryMedium()
    checks = [mem_high(), cpu_high()]
    with TimeSeriesStore(LogWriter(m), checks, clock=lambda: 42, config_sha="abc123"):
        pass
    [applied] = configs(m)
    assert applied.event == ConfigApplied(
        "abc123", tuple(sorted((cpu_high().identity, mem_high().identity))), 42
    )


def test_config_applied_without_a_known_commit_has_an_empty_sha() -> None:
    m = MemoryMedium()
    with open_memory_store(m, [cpu_high()]):
        pass
    [applied] = configs(m)
    assert applied.event.sha == ""  # checks built in code


def test_store_without_checks_writes_no_config_applied() -> None:
    m = MemoryMedium()
    with open_memory_store(m) as s:
        s.append(CPU, 1, 1.0)
    with open_memory_store(m):
        pass
    assert configs(m) == []


def test_the_first_start_with_checks_writes_config_applied_before_any_sample() -> None:
    m = MemoryMedium()
    with open_memory_store(m, [cpu_high()]) as s:
        lsn = s.append(CPU, 1, 1.0)
    [applied] = configs(m)
    assert lsn is not None
    assert applied.lsn < lsn


def test_a_new_check_on_old_data_announces_where_its_warm_up_ended() -> None:
    m = MemoryMedium()
    with open_memory_store(m) as s:
        s.append(CPU, 1, 1.0)
        s.append(CPU, 2, 0.1)  # warm-up: fired and resolved, about the past
        s.append(CPU, 3, 1.0)
        s.append(MEM, 3, 0.1)
    n = RecordingReceiver()
    with delivering(open_memory_store(m, [cpu_high(), mem_high()]), n):
        pass
    [t] = n.sent
    assert isinstance(t, AlertTransition)
    assert what(t) == ("cpu_high", OK, FIRING)
    assert (t.lsn, t.timestamp) == (configs(m)[0].lsn, 3)


def test_a_crash_before_the_closing_went_out_sends_it_again_at_the_same_lsn() -> None:
    m = MemoryMedium()
    with delivering(open_memory_store(m, [cpu_high(0.9)]), RecordingReceiver()) as s:
        s.append(CPU, 1, 1.0)
    with delivering(open_memory_store(m, [cpu_high(0.8)]), RecordingReceiver(down=True)):
        pass
    m = m.crash()
    n = RecordingReceiver()
    with delivering(open_memory_store(m, [cpu_high(0.8)]), n):
        pass
    [applied] = configs(m)[1:]  # none written again
    assert [(what(t), t.lsn) for t in n.sent] == [
        (("cpu_high", REMOVED), applied.lsn),
        (("cpu_high", OK, FIRING), applied.lsn),
    ]
    n = RecordingReceiver()
    with delivering(open_memory_store(m, [cpu_high(0.8)]), n):
        pass
    assert n.sent == []


def test_a_change_before_a_check_decided_anything_only_closes_the_old_identity() -> None:
    m = MemoryMedium()
    with delivering(open_memory_store(m, [cpu_high(0.9)]), RecordingReceiver()) as s:
        s.append(CPU, 1, 0.1)
    n = RecordingReceiver()
    with delivering(open_memory_store(m, [cpu_high(1.5)]), n):
        pass
    assert [(what(t), t.version) for t in n.sent] == [
        (("cpu_high", REMOVED), cpu_high(0.9).version)
    ]


def test_decisions_of_a_check_while_it_was_not_applied_are_discarded() -> None:
    m = MemoryMedium()
    with delivering(open_memory_store(m, [cpu_high()]), RecordingReceiver()) as s:
        s.append(CPU, 1, 1.0)
    with delivering(open_memory_store(m, []), RecordingReceiver()) as s:
        s.append(CPU, 2, 0.1)  # cpu_high isn't applied: this resolve is about nothing
        s.append(CPU, 3, 1.0)
    n = RecordingReceiver()
    with delivering(open_memory_store(m, [cpu_high()]), n):
        pass
    [t] = n.sent
    assert (what(t), t.lsn) == (("cpu_high", OK, FIRING), configs(m)[-1].lsn)


def test_a_subscribed_check_counts_as_new_on_the_next_start() -> None:
    m = MemoryMedium()
    n = RecordingReceiver()
    with delivering(open_memory_store(m, []), n) as s:
        s.subscribe(cpu_high())
        s.append(CPU, 1, 1.0)
    assert [what(t) for t in n.sent] == [("cpu_high", OK, FIRING)]
    assert configs(m) == []  # subscribe writes none
    n = RecordingReceiver()
    with delivering(open_memory_store(m, [cpu_high()]), n):
        pass
    # New to the config, so warmed up and its decisions discarded; but the
    # announcement starts from what receivers were told, FIRING, and the
    # check is still FIRING: nothing to say.
    [applied] = configs(m)
    assert applied.event.identities == (cpu_high().identity,)
    assert n.sent == []


def test_a_subscribed_check_whose_resolve_was_owed_is_resolved_on_the_next_start() -> None:
    # Receivers heard FIRING; the resolve was owed when the store stopped.
    # Warm-up discards it, so the announcement brings receivers to where
    # the check is now: from what they were told to OK.
    m = MemoryMedium()
    n = RecordingReceiver()
    with delivering(open_memory_store(m, []), n) as s:
        s.subscribe(cpu_high())
        s.append(CPU, 1, 1.0)
        n.down = True
        s.append(CPU, 2, 0.1)
    n = RecordingReceiver()
    with delivering(open_memory_store(m, [cpu_high()]), n):
        pass
    [t] = n.sent
    assert (what(t), t.lsn) == (("cpu_high", FIRING, OK), configs(m)[0].lsn)


def test_config_applied_reaches_every_projection() -> None:
    class Recorder:
        def __init__(self) -> None:
            self.seen: list[Any] = []

        def apply(self, entry: Recorded) -> None:
            self.seen.append(entry.event)

    m = MemoryMedium()
    live = Recorder()
    with open_memory_store(m, [live, cpu_high()]):
        pass
    replayed = Recorder()
    with open_memory_store(m, [replayed, cpu_high()]) as s:
        late = Recorder()
        s.subscribe(late)
    for r in (live, replayed, late):
        assert [type(e) for e in r.seen] == [CheckDefined, ConfigApplied]


def test_a_config_too_large_for_a_record_is_refused_before_anything_is_written() -> None:
    m = MemoryMedium()
    checks = [Check(f"{i:03}".ljust(255, "x"), CPU, threshold=0.9) for i in range(260)]
    with pytest.raises(ValueError, match="record"):
        open_memory_store(m, checks)
    assert MAX_PAYLOAD_SIZE < 260 * 255
    assert configs(m) == []


def test_config_applied_lists_identities_sorted_and_unique() -> None:
    with pytest.raises(ValueError, match="identities must be sorted and unique"):
        ConfigApplied("", ("b@1", "a@1"), 0)
    with pytest.raises(ValueError, match="identities must be sorted and unique"):
        ConfigApplied("", ("a@1", "a@1"), 0)


def _decided(
    check: str, version: str, host: str, frm: Alert.State, to: Alert.State, lsn: int
) -> AlertTransition:
    group = Labels.of({"host": host})
    return AlertTransition(
        check, version, group, frm, to, lsn, 0, SeriesId(1), Labels.of(CPU), 0.0, Cause.SAMPLE
    )


def test_open_alerts_keep_the_newest_decided_state_per_alert() -> None:
    x, y = Labels.of({"host": "x"}), Labels.of({"host": "y"})
    alerts = OpenAlerts()
    alerts.record(_decided("a", "1", "x", OK, FIRING, 10))
    alerts.record(_decided("a", "1", "y", OK, FIRING, 11))
    alerts.record(_decided("a", "2", "z", OK, FIRING, 12))  # another identity
    alerts.record(_decided("a", "1", "x", FIRING, OK, 20))
    alerts.record(_decided("a", "1", "x", OK, FIRING, 5))  # older: changes nothing
    assert alerts.open_for("a@1") == [(y, FIRING)]
    assert alerts.state("a@1", x) is OK
    assert alerts.state("a@1", Labels.of({"host": "q"})) is OK  # never decided
    assert alerts.open_for("nobody@0") == []
    assert alerts.open_identities() == {"a@1", "a@2"}
    alerts.close("a@1", 11)  # closed: everything decided up to 11 is
    alerts.close("a@1", 3)  # an older closing changes nothing
    assert alerts.open_for("a@1") == []
    assert alerts.open_identities() == {"a@2"}
    alerts.record(_decided("a", "1", "y", OK, FIRING, 30))  # back, and fired again
    assert alerts.state("a@1", y) is FIRING


def test_a_closing_is_refused_as_a_delivery_and_changes_nothing() -> None:
    # A delivery with no group is a removal's closing of every alert of its
    # identity: OpenAlerts takes it through close(), which knows the LSN
    # covers them all. Through delivered() it is refused, as one alert's
    # delivery with no alert named.
    alerts = OpenAlerts()
    alerts.record(_decided("a", "1", "x", OK, FIRING, 10))
    receipt = Receipt("oncall", "log", "ops", "ref")
    closing = Delivery(NotificationName("a", "1", None, 20), OK, 0, (receipt,))
    with pytest.raises(ValueError, match="close"):
        alerts.delivered(closing)
    assert alerts.open_for("a@1") == [(Labels.of({"host": "x"}), FIRING)]
    assert alerts.open_identities() == {"a@1"}


def test_an_alert_goes_from_ok_to_firing_or_back() -> None:
    pending = SeriesPhase.PENDING  # a series' phase, never an alert's state
    for frm, to in ((OK, OK), (FIRING, FIRING), (OK, pending), (pending, FIRING)):
        with pytest.raises(ValueError, match="an alert goes from OK to FIRING or back"):
            # A series phase where an alert state belongs: the refusal under test.
            _decided("a", "1", "x", frm, to, 1)  # type: ignore[arg-type]


# --- a failure at every write (docs/adr/0024) ---------------------------------


def test_every_write_failure_during_a_config_change_loses_and_invents_nothing() -> None:
    """Receivers end up told the truth: the old identity closed, the new one firing.

    A crash anywhere in the run, the first start included, then a restart
    with the new config: whatever was heard before the crash plus what the
    restart sends closes the old identity (if it was ever applied) and
    leaves the new one FIRING (if the sample made it). Nothing is invented:
    every closing and announcement sits at a ConfigApplied LSN, and only
    the expected kinds of notification are heard.
    """
    sent: list[Notification] = []
    old, new = cpu_high(0.9), cpu_high(0.8)

    def scenario(m: MemoryMedium) -> None:
        sent.clear()
        n = RecordingReceiver()
        n.sent = sent
        with delivering(open_memory_store(m, [cpu_high(0.9)]), n) as s:
            s.append(CPU, 1, 1.0)
        with delivering(open_memory_store(m, [cpu_high(0.8)]), n):
            pass

    def check(m: MemoryMedium) -> None:
        n = RecordingReceiver()
        with delivering(open_memory_store(m, [cpu_high(0.8)]), n):
            pass
        heard = sent + n.sent
        log = events(m)
        applied = [r for r in log if holds(r, ConfigApplied)]
        at_config = {r.lsn for r in applied}
        samples = [r.lsn for r in log if isinstance(r.event, SampleAppended)]

        # Only what is expected, where it is expected.
        kinds = {(t.version, REMOVED if isinstance(t, CheckRemoved) else t.to_state) for t in heard}
        assert kinds <= {(old.version, FIRING), (old.version, REMOVED), (new.version, FIRING)}
        for t in heard:
            if isinstance(t, CheckRemoved) or t.version == new.version:
                assert t.lsn in at_config  # a closing or an announcement
            else:
                assert t.lsn in samples  # the old check's own decision

        # The newest thing receivers heard per identity, by LSN.
        last: dict[str, Notification] = {}
        for t in sorted(heard, key=lambda t: t.lsn):
            last[t.version] = t
        if samples:
            assert what(last[new.version]) == ("cpu_high", OK, FIRING)
        else:
            assert new.version not in last
        if any(old.identity in r.event.identities for r in applied):
            assert last[old.version] == CheckRemoved("cpu_high", old.version, applied[-1].lsn)
        else:
            assert old.version not in last

        # One config listing the new identity, and a restart sends nothing more.
        assert sum(new.identity in r.event.identities for r in applied) == 1
        again = RecordingReceiver()
        with delivering(open_memory_store(m, [cpu_high(0.8)]), again):
            pass
        assert again.sent == []

    assert for_each_failure(scenario, check) > 5


# A threshold the check decides on and the one its version hashes are one
# value, a float (docs/adr/0026). 2**53 + 3 has no float of its own: the
# nearest is 2**53 + 4, 9007199254740996.0, so the integer and that float
# hash to one version. Compared as the integer, a sample of exactly
# 9007199254740996.0 is above 2**53 + 3 but not above the float: one
# identity deciding two ways, and a replay under the other spelling would
# meet a decision its own check never made.
BIG = 2**53 + 3
NEAREST = 9007199254740996.0  # written out: 2**53 + 4, the float nearest BIG
NEXT = 9007199254740998.0  # the next float above NEAREST


def _big(threshold: float) -> Check:
    return Check("big", CPU, threshold=threshold)


def test_an_integer_threshold_and_its_nearest_float_are_one_check() -> None:
    integer, nearest = _big(BIG), _big(NEAREST)
    assert integer.identity == nearest.identity
    # What each check sends: after a sample at the threshold (not above it,
    # so nothing), and after one above it (fired).
    heard: list[tuple[list[tuple[Any, ...]], list[tuple[Any, ...]]]] = []
    for check in (integer, nearest):
        n = RecordingReceiver()
        with delivering(open_memory_store(MemoryMedium(), [check]), n) as s:
            s.append(CPU, 1, NEAREST)
            at_threshold = [what(t) for t in n.sent]
            s.append(CPU, 2, NEXT)
        heard.append((at_threshold, [what(t) for t in n.sent]))
    assert heard[0] == heard[1] == ([], [("big", OK, FIRING)])
    # One value held, a float: the one the version hashes.
    assert type(integer.threshold) is float
    assert integer.threshold == nearest.threshold == NEAREST


def test_an_integer_threshold_that_rounds_down_is_held_as_the_float_below() -> None:
    # 2**53 + 1 lies halfway between 2**53 and 2**53 + 2; the tie goes to the
    # even neighbour, 2**53, below it. Held as 2**53, a sample of 2**53 + 2 is
    # above the threshold and fires, as it does for the float spelling.
    below = 9007199254740992.0  # written out: 2**53, the float nearest 2**53 + 1
    integer, nearest = _big(2**53 + 1), _big(below)
    assert integer.threshold == nearest.threshold == below
    assert integer.identity == nearest.identity
    for check in (integer, nearest):
        n = RecordingReceiver()
        with delivering(open_memory_store(MemoryMedium(), [check]), n) as s:
            s.append(CPU, 1, 9007199254740994.0)  # 2**53 + 2, the next float above
        assert [what(t) for t in n.sent] == [("big", OK, FIRING)]


# Versions computed at the base of the change that made the check hold its
# threshold as a float, written out: an exact threshold, as an integer or as
# a float, keeps the identity it had, so no running check is announced anew.
EXACT_VERSIONS = [
    pytest.param(Check("cpu", CPU, threshold=0.9), "18036b30916f5483", id="0.9"),
    pytest.param(Check("cpu", CPU, threshold=90), "659b7810df5c5fa1", id="90"),
    pytest.param(Check("cpu", CPU, threshold=90.0), "659b7810df5c5fa1", id="90.0"),
    pytest.param(Check("cpu", CPU, threshold=0), "9705b7824e264cd1", id="0"),
    pytest.param(Check("cpu", CPU, threshold=0.0), "9705b7824e264cd1", id="0.0"),
    pytest.param(Check("cpu", CPU, threshold=-5), "5aec9baf0cbcf6aa", id="-5"),
    pytest.param(Check("cpu", CPU, threshold=-5.0), "5aec9baf0cbcf6aa", id="-5.0"),
    pytest.param(Check("cpu", CPU, threshold=2**53), "b5dc610b5c6550c8", id="2**53"),
    pytest.param(
        Check("cpu", CPU, threshold=9007199254740992.0), "b5dc610b5c6550c8", id="2**53 as a float"
    ),
    pytest.param(Check("cpu", CPU, threshold=2**1024 - 2**971), "f5d793613c58278d", id="float max"),
    pytest.param(
        Check("cpu", CPU, threshold=1.7976931348623157e308),
        "f5d793613c58278d",
        id="float max as a float",
    ),
    pytest.param(
        Check("cpu_high", {"job": "api"}, threshold=90, debounce=Duration(10_000)),
        "f28eb6c4bca665e9",
        id="cpu_high",
    ),
    pytest.param(
        Check(
            "flap",
            {},
            threshold=1,
            debounce=Samples(3),
            resolve_debounce=Duration(60_000),
            max_gap=30_000,
            independent_by=("host",),
        ),
        "3a9aa205432b1585",
        id="every parameter",
    ),
    # Inexact as an integer, but the version always hashed the float: kept.
    # 2**53 + 1 is a tie that rounds down, to 2**53, so it is 2**53's check.
    pytest.param(Check("cpu", CPU, threshold=2**53 + 1), "b5dc610b5c6550c8", id="2**53 + 1"),
    pytest.param(_big(BIG), "7f716adcf3fea54b", id="2**53 + 3"),
    pytest.param(_big(NEAREST), "7f716adcf3fea54b", id="2**53 + 4 as a float"),
]


@pytest.mark.parametrize(("check", "version"), EXACT_VERSIONS)
def test_a_threshold_held_as_a_float_keeps_every_version(check: Check, version: str) -> None:
    assert check.version == version
