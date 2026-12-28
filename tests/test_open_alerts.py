"""An alert is open only under a definition in force (docs/adr/0027, docs/adr/0028).

What was decided of a check, or told a receiver, counts from its definition on and until the fact
that ends it. Of a life that is over nothing is kept, no mark of its end either, so what a store
holds and what a snapshot takes are as large as the checks in force, however many there were.

Seen from outside in two places. `status_view` says how many alerts a check that is out holds
open, which is what a client of the port is told. A snapshot has the state each alert was last
decided to be in, for the next start.

A report of a delivery that comes too late is refused, as what it names is owed no more. So a
`Delivered` of a life that is over, after the fact that ended it, is in no log that `ingest`
wrote, and here the real writer of the log is handed one (`_told`). A start has to read it right
all the same: it takes what a `Delivered` names for no damage.
"""

import itertools
from collections.abc import Callable, Iterator, Mapping
from dataclasses import replace
from pathlib import Path
from typing import override

import pytest

from gregoreo.facts.domain import Delivered, Delivery, Labels, Sample
from gregoreo.facts.domain.checks import Alert, Check
from gregoreo.facts.domain.checks.series_state import SeriesState
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery
from gregoreo.facts.domain.open_alerts import OpenAlertsState
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure import snapshot_codec
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests.bundling import change, in_force
from tests.check_facts import (
    HOT_60,
    HOT_60_IDENTITY,
    HOT_65,
    HOT_65_IDENTITY,
    NEW,
    NEW_IDENTITY,
    UP,
    UP_07,
    UP_07_IDENTITY,
    UP_IDENTITY,
)
from tests.reported_kinds import OF_ONE_IDENTITY, ONE_IDENTITY
from tests.shard_starts import TEMP_A, TEMP_B, Shard, made
from tests.stores import forge_snapshots, log_of, writer_of

OK, FIRING = Alert.State.OK, Alert.State.FIRING
ALL = Labels(())
"""The group of the one alert of a check that is not split."""
UP_A = {"__name__": "up", "host": "a"}

type Rows = tuple[tuple[str, Labels, int, Alert.State], ...]


class _Breaks(Check):
    """Raises at 90, and at the values in `also`: an error of the environment, that one start
    has and another has not."""

    also: tuple[float, ...] = ()

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        if sample.value in (90.0, *self.also):
            raise ZeroDivisionError
        return super().evaluate(current, sample)


class _BreaksAt50(_Breaks):
    also: tuple[float, ...] = (50.0,)


def _built(definition: bytes) -> Check:
    return made(_Breaks, definition)


def _built_to_break_at_50(definition: bytes) -> Check:
    return made(_BreaksAt50, definition)


@pytest.fixture
def shard(tmp_path: Path) -> Iterator[Shard]:
    data = tmp_path / "shard"
    data.mkdir()
    with Shard(data) as shard:
        shard.start(None, _built)
        yield shard


def _rows(shard: Shard) -> Rows:
    return shard.snapshot().open_alerts.decided


def _held(shard: Shard) -> dict[str, int]:
    """How many alerts each check that is out holds open, by its identity."""
    return dict(shard.store.status_view().quarantined_alerts)


def _bytes(shard: Shard) -> bytes:
    return b"".join(snapshot_codec.encode(shard.snapshot()))


def _report(shard: Shard, *lsns: int) -> None:
    """These decisions, or all that is owed if none is named, went out."""
    names = [NotificationName.of(one) for one in shard.store.owed if not lsns or one.lsn in lsns]
    assert len(names) >= len(lsns)
    reports = [ReportedDelivery(name, shard.now, ()) for name in names]
    assert shard.store.report_delivered(reports) == []


def _told(
    shard: Shard,
    identity: str,
    lsn: int,
    state: Alert.State,
    *,
    group: Labels | None = ALL,
    last: bool = True,
) -> None:
    """The log says, after all that it has, that a receiver was told of this alert."""
    check, _, version = identity.partition("@")
    shard.stop()
    with DiskMedium(shard.data, base_of) as medium:
        log = LogWriter(medium)
        try:
            for _ in log.recover()[1]:
                pass
            log.finish_recovery()
            name = NotificationName(check, version, group, lsn)
            log.append(Delivered((Delivery(name, state, shard.now, (), last=last),)))
        finally:
            log.close()


def _roll(shard: Shard, forged: Callable[[Snapshot], Snapshot] = lambda taken: taken) -> None:
    """The segment ends, and the next begins with a snapshot, which every start from here on takes
    its state from: this one too, as a log rolls when it is full, and here another store finds it so."""
    shard.stop()
    with Shard(shard.data, segment_size=1) as full:
        full.now = shard.now
        full.start(None, _built)
        forge_snapshots(writer_of(full.store), forged)
        segments = len(log_of(full.store).segments())
        full.store.roll_and_retain()
        assert len(log_of(full.store).segments()) == segments + 1
    shard.start(None, _built)


STARTS = pytest.mark.parametrize("full_read", [False, True], ids=["hot tail", "whole log"])


# --- a life, and the one after it -------------------------------------------------------------


@pytest.mark.parametrize("after", [HOT_60, HOT_65], ids=["the same again", "another version"])
@pytest.mark.parametrize("told", [False, True], ids=["owed", "delivered"])
def test_a_check_that_is_out_holds_the_alerts_of_its_own_life(
    shard: Shard, after: bytes, *, told: bool
) -> None:
    """The first life ends with its alert open. The second goes out twice: before it decided
    anything, and with an alert of its own."""
    identity = {HOT_60: HOT_60_IDENTITY, HOT_65: HOT_65_IDENTITY}[after]
    change(shard.store, {"hot": HOT_60})
    fired = shard.sample(1_000, 66.0)
    if told:
        _report(shard)
    shard.sample(2_000, 90.0)
    assert _held(shard) == {HOT_60_IDENTITY: 1}
    assert _rows(shard) == ((HOT_60_IDENTITY, ALL, fired, FIRING),)

    def again() -> None:
        change(shard.store, {"hot": None})
        assert (_held(shard), _rows(shard)) == ({}, ())
        change(shard.store, {"hot": after})
        assert (_held(shard), _rows(shard)) == ({}, ())

    again()
    shard.sample(3_000, 90.0)
    assert (_held(shard), _rows(shard)) == ({identity: 0}, ())
    again()
    fired = shard.sample(4_000, 66.0)
    shard.sample(5_000, 90.0)
    assert _held(shard) == {identity: 1}
    for full_read in (False, True):
        shard.start(None, _built, full_read=full_read)
        assert _held(shard) == {identity: 1}
        assert _rows(shard) == ((identity, ALL, fired, FIRING),)


def test_two_definitions_of_one_identity_are_two_lives(shard: Shard) -> None:
    """Other bytes and the same 64 bits of a hash. The second may come once the first has
    ended, and by the identity alone nobody could tell its alerts from the first's."""
    first, second = OF_ONE_IDENTITY
    change(shard.store, {"up": first})
    fired = shard.sample(1_000, 0.4, UP_A)
    assert _rows(shard) == ((ONE_IDENTITY, ALL, fired, FIRING),)
    change(shard.store, {"up": None})
    [defined] = change(shard.store, {"up": second})
    assert _rows(shard) == ()
    _told(shard, ONE_IDENTITY, fired, FIRING)
    shard.start(None, _built)
    assert _rows(shard) == ()
    fired = shard.sample(2_000, 0.7, UP_A)
    assert fired > defined
    assert _rows(shard) == ((ONE_IDENTITY, ALL, fired, FIRING),)


@STARTS
def test_a_removal_and_a_return_after_the_snapshot_leave_nothing_of_it(
    shard: Shard, *, full_read: bool
) -> None:
    """The snapshot a start takes its state from has the alert open. The check ended after it,
    and is back with the same bytes, or it is gone for good."""
    change(shard.store, {"hot": HOT_60, "up": UP})
    shard.sample(1_000, 66.0)
    shard.sample(1_000, 0.9, UP_A)
    _roll(shard)
    change(shard.store, {"hot": None, "up": None})
    change(shard.store, {"hot": HOT_60})
    shard.start(None, _built, full_read=full_read)
    assert _rows(shard) == ()
    # What was open in the first life is a new alert in the second.
    fired = shard.sample(2_000, 66.0)
    for at in (3_000, 4_000, 5_000):  # and a roll takes it, as does the start after it
        assert _rows(shard) == ((HOT_60_IDENTITY, ALL, fired, FIRING),)
        shard.sample(at, 66.0)
        _roll(shard)
        shard.start(None, _built, full_read=full_read)


# --- a delivery that the log tells of late ----------------------------------------------------


@STARTS
@pytest.mark.parametrize("rolled", [False, True], ids=["one segment", "from a snapshot"])
@pytest.mark.parametrize(
    "then", [None, HOT_60, HOT_65], ids=["removed", "the same again", "another version"]
)
def test_a_delivery_of_a_life_that_is_over_changes_nothing(
    shard: Shard, then: bytes | None, *, rolled: bool, full_read: bool
) -> None:
    change(shard.store, {"hot": HOT_60, "up": UP})
    first = shard.sample(1_000, 66.0)
    ended = shard.sample(2_000, 50.0)
    other = shard.sample(2_000, 0.9, UP_A)
    change(shard.store, {"hot": None})
    if then is not None:
        change(shard.store, {"hot": then})
    if rolled:
        _roll(shard)

    def _late() -> None:
        for lsn, state in ((first, FIRING), (ended, OK)):
            _told(shard, HOT_60_IDENTITY, lsn, state)
            shard.start(None, _built, full_read=full_read)

    # It opens nothing.
    rest: Rows = ((UP_IDENTITY, ALL, other, FIRING),)
    _late()
    assert _rows(shard) == rest
    if then is None:
        return
    identity = {HOT_60: HOT_60_IDENTITY, HOT_65: HOT_65_IDENTITY}[then]
    # It closes nothing, and moves nothing.
    now = shard.sample(3_000, 66.0)
    _late()
    assert _rows(shard) == ((identity, ALL, now, FIRING), *rest)
    # A check that is out holds that one alone.
    shard.sample(4_000, 90.0)
    _late()
    assert _held(shard) == {identity: 1}


@STARTS
@pytest.mark.parametrize(("of", "counts"), [(-1, 0), (0, 1), (1, 1)], ids=["below", "at", "above"])
def test_a_delivery_counts_from_the_lsn_of_the_definition_in_force_on(
    shard: Shard, of: int, counts: int, *, full_read: bool
) -> None:
    """Of the second definition of one identity: the first lies far below."""
    change(shard.store, {"hot": HOT_60})
    change(shard.store, {"hot": None})
    [defined] = change(shard.store, {"hot": HOT_60})
    shard.sample(1_000, 90.0)
    assert _held(shard) == {HOT_60_IDENTITY: 0}
    _told(shard, HOT_60_IDENTITY, defined + of, FIRING)
    shard.start(None, _built, full_read=full_read)
    assert _held(shard) == {HOT_60_IDENTITY: counts}
    assert _rows(shard) == ((HOT_60_IDENTITY, ALL, defined + of, FIRING),) * counts


@STARTS
def test_a_delivery_of_another_version_counts_for_none(shard: Shard, *, full_read: bool) -> None:
    """Though it names an LSN of the version in force, which the check has under the same name."""
    change(shard.store, {"hot": HOT_60})
    [defined] = change(shard.store, {"hot": HOT_65})
    shard.sample(1_000, 90.0)
    _told(shard, HOT_60_IDENTITY, defined, FIRING)
    shard.start(None, _built, full_read=full_read)
    assert _held(shard) == {HOT_65_IDENTITY: 0}
    assert _rows(shard) == ()


@STARTS
def test_a_closing_or_a_part_that_was_delivered_opens_and_closes_nothing(
    shard: Shard, *, full_read: bool
) -> None:
    """A check's closing names no group, and is not the alert of a check that is not split; and
    of a notification that goes in parts the last one counts."""
    [defined] = change(shard.store, {"hot": HOT_60})
    _told(shard, HOT_60_IDENTITY, defined, FIRING, last=False)
    shard.start(None, _built, full_read=full_read)
    assert _rows(shard) == ()
    fired = shard.sample(1_000, 66.0)
    later = shard.sample(2_000, 66.0)
    _told(shard, HOT_60_IDENTITY, later, OK, group=None)
    _told(shard, HOT_60_IDENTITY, later, OK, last=False)
    shard.start(None, _built, full_read=full_read)
    assert _rows(shard) == ((HOT_60_IDENTITY, ALL, fired, FIRING),)
    shard.sample(3_000, 90.0)
    assert _held(shard) == {HOT_60_IDENTITY: 1}


@pytest.mark.parametrize("told", [False, True], ids=["owed", "delivered"])
def test_what_receivers_were_told_is_open_though_a_start_does_not_decide_it(
    shard: Shard, *, told: bool
) -> None:
    """An error of the environment takes the check out at an earlier sample than the one it
    fired at. A start then decides that alert no more, but a receiver that was told holds it."""
    change(shard.store, {"hot": HOT_60})
    raises = shard.sample(1_000, 50.0)
    fired = shard.sample(2_000, 66.0)
    if told:
        _report(shard)
    shard.start(None, _built_to_break_at_50)
    assert [out.lsn for out in shard.store.quarantined] == [raises]
    assert _held(shard) == {HOT_60_IDENTITY: int(told)}
    assert _rows(shard) == ((HOT_60_IDENTITY, ALL, fired, FIRING),) * told


@STARTS
def test_a_start_holds_the_alerts_of_the_newest_snapshot_and_no_others(
    shard: Shard, *, full_read: bool
) -> None:
    """One that reads the whole log meets the `Delivered` of an alert on its way to a snapshot that
    does not have it, and holds what one that reads the hot tail alone does. No store takes such
    a snapshot: the two would differ after a mistake in one."""
    change(shard.store, {"hot": HOT_60})
    shard.sample(1_000, 66.0)
    _report(shard)
    _roll(shard, lambda taken: replace(taken, open_alerts=OpenAlertsState(())))
    shard.start(None, _built, full_read=full_read)
    assert _rows(shard) == ()
    shard.sample(2_000, 90.0)
    assert _held(shard) == {HOT_60_IDENTITY: 0}


@STARTS
@pytest.mark.parametrize("rolled", [False, True], ids=["one segment", "from a snapshot"])
def test_a_delivery_of_an_earlier_decision_reopens_no_alert(
    shard: Shard, *, rolled: bool, full_read: bool
) -> None:
    """Of one life the newest decision counts, not the last that was told. That an alert is OK is
    in the snapshot for this: the start does not decide it again."""
    change(shard.store, {"hot": HOT_60})
    fired = shard.sample(1_000, 66.0)
    ended = shard.sample(2_000, 50.0)
    if rolled:
        _roll(shard)
    _report(shard, fired)
    row: Rows = ((HOT_60_IDENTITY, ALL, ended, OK),)
    assert _rows(shard) == row
    shard.start(None, _built, full_read=full_read)
    assert _rows(shard) == row
    shard.sample(3_000, 90.0)
    assert _held(shard) == {HOT_60_IDENTITY: 0}


BY_HOST = HOT_60.replace(b'"matcher"', b'"independent_by":["host"],"matcher"')


@pytest.mark.parametrize("rolled", [False, True], ids=["one segment", "from a snapshot"])
def test_each_alert_of_a_split_check_counts(shard: Shard, *, rolled: bool) -> None:
    """And a snapshot has them in the order of their groups, not in that of the decisions."""
    change(shard.store, {"hot": BY_HOST})
    identity = shard.snapshot().definitions["hot"].event.identity
    fired_b = shard.sample(1_000, 66.0, TEMP_B)
    fired_a = shard.sample(1_000, 66.0, TEMP_A)
    if rolled:
        _roll(shard)
    assert _rows(shard) == (
        (identity, Labels.of({"host": "a"}), fired_a, FIRING),
        (identity, Labels.of({"host": "b"}), fired_b, FIRING),
    )
    shard.sample(2_000, 90.0)
    assert _held(shard) == {identity: 2}


UP2 = UP.replace(b'"name":"up"', b'"name":"up2"')


@pytest.mark.parametrize("then", [None, UP_07], ids=["removed", "redefined"])
@pytest.mark.parametrize("ended", [False, True], ids=["open", "ok"])
def test_an_end_takes_every_alert_of_its_check_and_none_of_another(
    shard: Shard, then: bytes | None, *, ended: bool
) -> None:
    """One that is OK too, and none of a check whose name begins with the name of this one."""
    change(shard.store, {"up": UP, "up2": UP2})
    identity = shard.snapshot().definitions["up2"].event.identity
    decided, state = shard.sample(1_000, 0.9, UP_A), FIRING
    if ended:
        decided, state = shard.sample(2_000, 0.1, UP_A), OK
    rows: Rows = ((identity, ALL, decided, state), (UP_IDENTITY, ALL, decided, state))
    assert _rows(shard) == rows
    change(shard.store, {"up": then})
    assert _rows(shard) == rows[:1]


# --- what is kept, and how much ---------------------------------------------------------------

LAST: Mapping[str, bytes] = {"hot": HOT_65, "up": UP_07, "new": NEW}


def _a_round(shard: Shard, at: int, checks: Mapping[str, bytes]) -> None:
    """These checks for one sample each, which opens an alert of each; then none is left."""
    change(shard.store, checks)
    shard.sample(at, 66.0)
    shard.sample(at, 0.9, UP_A)
    _report(shard)
    change(shard.store, dict.fromkeys(checks))
    _report(shard)


def _redefined(shard: Shard, at: int, checks: Mapping[str, bytes]) -> None:
    """The same with another version of two in between, and no removal of them."""
    change(shard.store, checks)
    shard.sample(at, 66.0)
    change(shard.store, {"hot": HOT_60, "up": UP})
    shard.sample(at, 0.9, UP_A)
    _a_round(shard, at + 1, checks)


@pytest.mark.parametrize("how", [_a_round, _redefined], ids=["removed", "redefined"])
@pytest.mark.parametrize("starts", ["none", "hot tail", "whole log", "a roll"])
def test_a_snapshot_is_as_large_as_the_checks_in_force_however_many_ended(
    tmp_path: Path, how: Callable[[Shard, int, Mapping[str, bytes]], None], starts: str
) -> None:
    """Held to a shard that never had but the last definitions. An LSN takes 8 bytes wherever it
    is, so the two snapshots are of one size. A mark of a check that ended would add some 30."""

    def lived(rounds: int) -> tuple[int, Rows, dict[str, int]]:
        data = tmp_path / str(rounds)
        data.mkdir()
        with Shard(data) as shard:
            shard.start(None, _built)
            if rounds == 0:  # the series alone
                shard.sample(1, 66.0)
                shard.sample(1, 0.9, UP_A)
            for n in range(rounds):
                how(shard, 1_000 * (n + 1), LAST)
                if starts != "none":
                    if starts == "a roll":
                        _roll(shard)
                    shard.start(None, _built, full_read=starts == "whole log")
            change(shard.store, LAST)
            fired = shard.sample(1_000_000, 66.0)
            up = shard.sample(1_000_000, 0.9, UP_A)
            _report(shard)
            return len(_bytes(shard)), _rows(shard), {"hot": fired, "up": up}

    size, _, _ = lived(0)
    for rounds in (1, 12):
        grown, rows, at = lived(rounds)
        assert rows == (
            (HOT_65_IDENTITY, ALL, at["hot"], FIRING),
            (NEW_IDENTITY, ALL, at["hot"], FIRING),
            (UP_07_IDENTITY, ALL, at["up"], FIRING),
        )
        assert grown == size


def _of_length_three(name: str) -> bytes:
    """`NEW` under another name as long as its own: a fact about it takes as many bytes."""
    assert len(name) == 3
    return NEW.replace(b'"name":"new"', f'"name":"{name}"'.encode())


@pytest.mark.parametrize("rolled", [False, True], ids=["one segment", "from a snapshot"])
def test_shards_that_differ_in_what_is_over_have_the_same_snapshot(
    tmp_path: Path, *, rolled: bool
) -> None:
    """Three pasts of facts of the same sizes, so of the same LSNs, and one present: nothing
    the three do from here on tells them apart, and so nor do their snapshots."""
    taken: list[tuple[bytes, dict[str, int]]] = []
    for past in (("aaa", "bbb"), ("ccc", "ddd"), ("ccc", "ccc")):
        data = tmp_path / "-".join(past)
        data.mkdir()
        with Shard(data) as shard:
            shard.start(None, _built)
            at = itertools.count(1_000)
            for name in past:
                change(shard.store, {name: _of_length_three(name)})
                shard.sample(next(at), 62.0)
                change(shard.store, {name: None})
                _report(shard)
            change(shard.store, {"hot": HOT_60})
            fired = shard.sample(next(at), 66.0)
            if rolled:
                _roll(shard)
            for full_read in (False, True):
                live = _bytes(shard)
                shard.start(None, _built, full_read=full_read)
                assert _bytes(shard) == live
            assert _rows(shard) == ((HOT_60_IDENTITY, ALL, fired, FIRING),)
            taken.append((_bytes(shard), in_force(shard.store)))
    assert taken[0] == taken[1] == taken[2]


def test_a_store_of_no_check_has_no_open_alert_in_its_snapshot(shard: Shard) -> None:
    """Whatever it had: as one that never had a check."""
    never = shard.snapshot().open_alerts
    assert never == OpenAlertsState(())
    change(shard.store, {"hot": HOT_60, "up": UP})
    shard.sample(1_000, 66.0)
    change(shard.store, {"hot": None, "up": None})
    assert shard.snapshot().open_alerts == never
