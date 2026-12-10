"""A check's identity, the config that was applied, and what a change sends (docs/adr/0026).

A changed check is a new check: its old identity (name@content hash) goes,
a new one comes. `ConfigApplied` records every change of the set of
identities, and its LSN is where the store closes the alerts of identities
that went and announces those of identities that came. Receivers are
never left with an alert nobody will resolve.
"""

import math

import pytest

from gregoreo import open_memory_store
from gregoreo.application import TimeSeriesStore
from gregoreo.domain import (
    ConfigApplied,
    Delivered,
    Labels,
    Receipt,
    Recorded,
    SampleAppended,
    SeriesId,
)
from gregoreo.domain.checks import CheckState, ThresholdCheck, Transition
from gregoreo.domain.open_alerts import OpenAlerts
from gregoreo.infrastructure.medium import MemoryMedium
from gregoreo.infrastructure.tenant_log import TenantLog
from gregoreo.infrastructure.wal import MAX_PAYLOAD_SIZE
from tests.faults import for_each_failure

OK, PENDING, FIRING = CheckState.OK, CheckState.PENDING, CheckState.FIRING
CPU = {"__name__": "cpu"}
MEM = {"__name__": "mem"}
ONCALL = Receipt("alice", "slack", "#oncall")


class RecordingNotifier:
    """Records what it sends, to on-call; fails while `down` is set.

    With a receipt: a removed check is closed for whoever was told, and
    the Delivered records are how the store knows who was.
    """

    def __init__(self, down: bool = False) -> None:
        self.down = down
        self.sent: list[Transition] = []

    def notify(self, transition: Transition) -> list[Receipt]:
        if self.down:
            raise RuntimeError("notifier is down")
        self.sent.append(transition)
        return [ONCALL]


def cpu_high(threshold: float = 0.9) -> ThresholdCheck:
    return ThresholdCheck("cpu_high", CPU, threshold=threshold)


def mem_high() -> ThresholdCheck:
    return ThresholdCheck("mem_high", MEM, threshold=0.9)


def events(m: MemoryMedium) -> list[Recorded]:
    """Every event a restart would read (no store may be open on `m`)."""
    log = TenantLog(m)
    try:
        return list(log.recover())
    finally:
        log.close()


def event_at(m: MemoryMedium, lsn: int):
    [event] = [r.event for r in events(m) if r.lsn == lsn]
    return event


def configs(m: MemoryMedium) -> list[Recorded[ConfigApplied]]:
    return [r for r in events(m) if isinstance(r.event, ConfigApplied)]


def what(t: Transition) -> tuple:
    return (t.check, t.from_state, t.to_state)


def test_removing_a_check_closes_its_open_alerts():
    m = MemoryMedium()
    with open_memory_store(m, [cpu_high()], RecordingNotifier()) as s:
        s.append(CPU, 1, 1.0)
    m = m.crash()
    n = RecordingNotifier()
    with open_memory_store(m, [], n):
        pass
    [t] = n.sent
    assert what(t) == ("cpu_high", FIRING, OK)
    assert isinstance(event_at(m, t.lsn), ConfigApplied)
    assert t.version == cpu_high().version
    assert t.timestamp == 1  # the newest sample of the series: when the config met the data
    assert math.isnan(t.value)  # no sample decided it, the config did


def test_changing_a_check_closes_the_old_identity_and_announces_the_new():
    m = MemoryMedium()
    with open_memory_store(m, [cpu_high(0.9)], RecordingNotifier()) as s:
        s.append(CPU, 1, 1.0)
    n = RecordingNotifier()
    with open_memory_store(m, [cpu_high(0.8)], n):
        pass
    old, new = n.sent
    assert what(old) == ("cpu_high", FIRING, OK)
    assert what(new) == ("cpu_high", OK, FIRING)
    assert old.lsn == new.lsn
    assert (old.version, new.version) == (cpu_high(0.9).version, cpu_high(0.8).version)
    assert old.version != new.version


def test_changed_check_that_is_ok_now_only_closes():
    m = MemoryMedium()
    with open_memory_store(m, [cpu_high(0.9)], RecordingNotifier()) as s:
        s.append(CPU, 1, 1.0)
    n = RecordingNotifier()
    with open_memory_store(m, [cpu_high(1.5)], n):
        pass
    [t] = n.sent
    assert (what(t), t.version) == (("cpu_high", FIRING, OK), cpu_high(0.9).version)


def test_unchanged_checks_write_no_config_applied_and_send_nothing():
    m = MemoryMedium()
    with open_memory_store(m, [cpu_high(), mem_high()], RecordingNotifier()) as s:
        s.append(CPU, 1, 1.0)
    n = RecordingNotifier()
    # Another order, other objects: the same identities.
    with open_memory_store(m, [mem_high(), cpu_high()], n):
        pass
    assert n.sent == []
    assert len(configs(m)) == 1


def test_owed_notifications_of_a_removed_check_go_out_before_its_closing():
    m = MemoryMedium()
    with open_memory_store(m, [cpu_high()], RecordingNotifier(down=True)) as s:
        fired = s.append(CPU, 1, 1.0)  # owed: the notifier is down
    with open_memory_store(m, [], RecordingNotifier(down=True)):
        pass  # removed; the closing is owed too
    n = RecordingNotifier()
    # Back again: the store has the check, so replay rebuilds what it owed.
    with open_memory_store(m, [cpu_high()], n):
        pass
    removed, added = [r.lsn for r in configs(m)][1:]
    assert [(what(t), t.lsn) for t in n.sent] == [
        (("cpu_high", OK, FIRING), fired),
        (("cpu_high", FIRING, OK), removed),
        (("cpu_high", OK, FIRING), added),
    ]


def test_a_removed_check_is_closed_from_what_was_delivered():
    # The check is gone, so its decisions can't be rebuilt: what receivers
    # were told (Delivered) is what the store knows. A resolve still owed
    # when it went is covered by the closing.
    m = MemoryMedium()
    n = RecordingNotifier()
    with open_memory_store(m, [cpu_high()], n) as s:
        s.append(CPU, 1, 1.0)
        n.down = True
        s.append(CPU, 2, 0.1)  # resolved, but owed
    n = RecordingNotifier()
    with open_memory_store(m, [], n):
        pass
    [t] = n.sent
    assert what(t) == ("cpu_high", FIRING, OK)
    assert isinstance(event_at(m, t.lsn), ConfigApplied)


def test_a_removed_check_whose_notifications_reached_nobody_has_nothing_to_close():
    class Nobody(RecordingNotifier):
        def notify(self, transition: Transition) -> list[Receipt]:
            super().notify(transition)
            return []  # sent, to nobody (no route, say)

    m = MemoryMedium()
    with open_memory_store(m, [cpu_high()], Nobody()) as s:
        s.append(CPU, 1, 1.0)
    n = RecordingNotifier()
    with open_memory_store(m, [], n):
        pass
    assert n.sent == []
    assert len(configs(m)) == 2


def test_a_check_that_came_and_went_is_closed_from_what_was_delivered():
    m = MemoryMedium()
    with open_memory_store(m, [cpu_high()], RecordingNotifier()) as s:
        s.append(CPU, 1, 1.0)
    with open_memory_store(m, [mem_high()], RecordingNotifier()):
        pass  # cpu_high closed
    with open_memory_store(m, [mem_high(), cpu_high(0.8)], RecordingNotifier()):
        pass  # announced
    n = RecordingNotifier()
    with open_memory_store(m, [], n):
        pass
    [t] = n.sent
    assert (what(t), t.version) == (("cpu_high", FIRING, OK), cpu_high(0.8).version)


def test_config_applied_records_the_sha():
    m = MemoryMedium()
    checks = [mem_high(), cpu_high()]
    with TimeSeriesStore(TenantLog(m), checks, clock=lambda: 42, config_sha="abc123"):
        pass
    [applied] = configs(m)
    assert applied.event == ConfigApplied(
        "abc123", tuple(sorted((cpu_high().identity, mem_high().identity))), 42
    )


def test_config_applied_without_a_known_commit_has_an_empty_sha():
    m = MemoryMedium()
    with open_memory_store(m, [cpu_high()]):
        pass
    [applied] = configs(m)
    assert applied.event.sha == ""  # checks built in code


def test_store_without_checks_writes_no_config_applied():
    m = MemoryMedium()
    with open_memory_store(m) as s:
        s.append(CPU, 1, 1.0)
    with open_memory_store(m):
        pass
    assert configs(m) == []


def test_the_first_start_with_checks_writes_config_applied_before_any_sample():
    m = MemoryMedium()
    with open_memory_store(m, [cpu_high()]) as s:
        lsn = s.append(CPU, 1, 1.0)
    [applied] = configs(m)
    assert applied.lsn < lsn


def test_a_new_check_on_old_data_announces_where_its_warm_up_ended():
    m = MemoryMedium()
    with open_memory_store(m) as s:
        s.append(CPU, 1, 1.0)
        s.append(CPU, 2, 0.1)  # warm-up: fired and resolved, about the past
        s.append(CPU, 3, 1.0)
        s.append(MEM, 3, 0.1)
    n = RecordingNotifier()
    with open_memory_store(m, [cpu_high(), mem_high()], n):
        pass
    [t] = n.sent
    assert what(t) == ("cpu_high", OK, FIRING)
    assert (t.lsn, t.timestamp) == (configs(m)[0].lsn, 3)


def test_a_crash_before_the_closing_went_out_sends_it_again_at_the_same_lsn():
    m = MemoryMedium()
    with open_memory_store(m, [cpu_high(0.9)], RecordingNotifier()) as s:
        s.append(CPU, 1, 1.0)
    with open_memory_store(m, [cpu_high(0.8)], RecordingNotifier(down=True)):
        pass
    m = m.crash()
    n = RecordingNotifier()
    with open_memory_store(m, [cpu_high(0.8)], n):
        pass
    [applied] = configs(m)[1:]  # none written again
    assert [(what(t), t.lsn) for t in n.sent] == [
        (("cpu_high", FIRING, OK), applied.lsn),
        (("cpu_high", OK, FIRING), applied.lsn),
    ]
    n = RecordingNotifier()
    with open_memory_store(m, [cpu_high(0.8)], n):
        pass
    assert n.sent == []


def test_a_change_before_a_check_decided_anything_sends_nothing():
    m = MemoryMedium()
    with open_memory_store(m, [cpu_high(0.9)], RecordingNotifier()) as s:
        s.append(CPU, 1, 0.1)
    n = RecordingNotifier()
    with open_memory_store(m, [cpu_high(1.5)], n):
        pass
    assert n.sent == []
    assert len(configs(m)) == 2  # the set changed all the same


def test_decisions_of_a_check_while_it_was_not_applied_are_discarded():
    m = MemoryMedium()
    with open_memory_store(m, [cpu_high()], RecordingNotifier()) as s:
        s.append(CPU, 1, 1.0)
    with open_memory_store(m, [], RecordingNotifier()) as s:
        s.append(CPU, 2, 0.1)  # cpu_high isn't applied: this resolve is about nothing
        s.append(CPU, 3, 1.0)
    n = RecordingNotifier()
    with open_memory_store(m, [cpu_high()], n):
        pass
    [t] = n.sent
    assert (what(t), t.lsn) == (("cpu_high", OK, FIRING), configs(m)[-1].lsn)


def test_a_subscribed_check_counts_as_new_on_the_next_start():
    m = MemoryMedium()
    n = RecordingNotifier()
    with open_memory_store(m, [], n) as s:
        s.subscribe(cpu_high())
        s.append(CPU, 1, 1.0)
    assert [what(t) for t in n.sent] == [("cpu_high", OK, FIRING)]
    assert configs(m) == []  # subscribe writes none
    n = RecordingNotifier()
    with open_memory_store(m, [cpu_high()], n):
        pass
    # New to the config, so warmed up and its decisions discarded; but the
    # announcement starts from what receivers were told, FIRING, and the
    # check is still FIRING: nothing to say.
    [applied] = configs(m)
    assert applied.event.identities == (cpu_high().identity,)
    assert n.sent == []


def test_a_subscribed_check_whose_resolve_was_owed_is_resolved_on_the_next_start():
    # Receivers heard FIRING; the resolve was owed when the store stopped.
    # Warm-up discards it, so the announcement brings receivers to where
    # the check is now: from what they were told to OK.
    m = MemoryMedium()
    n = RecordingNotifier()
    with open_memory_store(m, [], n) as s:
        s.subscribe(cpu_high())
        s.append(CPU, 1, 1.0)
        n.down = True
        s.append(CPU, 2, 0.1)
    n = RecordingNotifier()
    with open_memory_store(m, [cpu_high()], n):
        pass
    [t] = n.sent
    assert (what(t), t.lsn) == (("cpu_high", FIRING, OK), configs(m)[0].lsn)


def test_config_applied_reaches_every_projection():
    class Recorder:
        def __init__(self) -> None:
            self.seen: list = []

        def apply(self, entry) -> None:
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
        assert [type(e) for e in r.seen] == [ConfigApplied]


def test_a_config_too_large_for_a_record_is_refused_before_anything_is_written():
    m = MemoryMedium()
    name = "x" * 1000
    checks = [ThresholdCheck(f"{name}{i}", CPU, threshold=0.9) for i in range(100)]
    with pytest.raises(ValueError, match="record"):
        open_memory_store(m, checks)
    assert MAX_PAYLOAD_SIZE < 100 * 1000
    assert configs(m) == []


def test_config_applied_lists_identities_sorted_and_unique():
    with pytest.raises(ValueError):
        ConfigApplied("", ("b@1", "a@1"), 0)
    with pytest.raises(ValueError):
        ConfigApplied("", ("a@1", "a@1"), 0)


def _transition(check, version, series, frm, to, lsn) -> Transition:
    return Transition(check, version, SeriesId(series), Labels.of(CPU), frm, to, lsn, 0, 0.0)


def test_open_alerts_keep_the_newest_decided_state_that_is_not_ok():
    alerts = OpenAlerts()
    alerts.record(_transition("a", "1", 1, OK, FIRING, 10))
    alerts.record(_transition("a", "1", 2, OK, PENDING, 11))
    alerts.record(_transition("a", "2", 3, OK, FIRING, 12))  # another identity
    alerts.record(_transition("a", "1", 1, FIRING, OK, 20))
    alerts.record(_transition("a", "1", 1, OK, FIRING, 5))  # older: changes nothing
    assert [(s, st) for s, _, st in alerts.open_for("a@1")] == [(SeriesId(2), PENDING)]
    assert alerts.state("a@1", SeriesId(1)) is OK
    assert alerts.state("a@1", SeriesId(9)) is OK  # never decided
    assert alerts.open_for("nobody@0") == []


# --- a failure at every write (docs/adr/0024) ---------------------------------


def test_every_write_failure_during_a_config_change_loses_and_invents_nothing():
    """Receivers end up told the truth: the old identity closed, the new one firing.

    A crash in the first start (before the change) is part of the run too.
    Its known limit: a notification that went out without its Delivered
    record becoming durable, about a check removed at the very next start,
    can't be closed (the store has neither the check nor a record of it).
    So the old identity is only required to be closed if a Delivered
    record says it was announced.
    """
    sent: list[Transition] = []
    old, new = cpu_high(0.9), cpu_high(0.8)

    def scenario(m: MemoryMedium) -> None:
        sent.clear()
        n = RecordingNotifier()
        n.sent = sent
        with open_memory_store(m, [cpu_high(0.9)], n) as s:
            s.append(CPU, 1, 1.0)
        with open_memory_store(m, [cpu_high(0.8)], n):
            pass

    def check(m: MemoryMedium) -> None:
        n = RecordingNotifier()
        with open_memory_store(m, [cpu_high(0.8)], n):
            pass
        heard = sent + n.sent
        delivered_old = any(
            d.version == old.version
            for r in events(m)
            if isinstance(r.event, Delivered)
            for d in r.event.deliveries
        )
        # The newest thing receivers heard per identity, by LSN.
        last: dict[str, Transition] = {}
        for t in sorted(heard, key=lambda t: t.lsn):
            last[t.version] = t
        if any(isinstance(r.event, SampleAppended) for r in events(m)):
            assert last[new.version].to_state is FIRING
        else:
            assert new.version not in last
        if delivered_old:
            assert last[old.version].to_state is OK
        # Nothing invented: one decision per identity and LSN, at most one
        # config listing the new identity, and a restart sends nothing more.
        distinct = {(t.version, t.lsn): t.to_state for t in heard}
        assert len(distinct) == len({(t.version, t.lsn, t.to_state) for t in heard})
        assert sum(new.identity in r.event.identities for r in configs(m)) == 1
        again = RecordingNotifier()
        with open_memory_store(m, [cpu_high(0.8)], again):
            pass
        assert again.sent == []

    assert for_each_failure(scenario, check) > 5
