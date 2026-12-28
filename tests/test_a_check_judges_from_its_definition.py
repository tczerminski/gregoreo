"""A check judges only what was written after its definition (docs/adr/0089).

A check begins where its `CheckDefined` stands in the log: it follows every live series its
matcher takes, each in `ok` with nothing seen. No sample from before is given to it, neither
the hot tail's nor the newest that the registry holds. So a debounce counts from the first
sample after the definition, a check with none opens its alert at the next sample, and a
definition decides nothing but the closing of the version it replaces.

Every value here was worked out by hand from that rule. Each store is on a disk, and a restart
is a new store over the files the one before left: what was owed is owed again.
"""

from collections.abc import Iterator, Mapping
from pathlib import Path

import pytest

from gregoreo.facts.domain import CheckDefined, CheckQuarantined, SeriesId
from gregoreo.facts.domain.audit import CheckDefinedEntry, CheckRemovedEntry
from gregoreo.facts.domain.checks import Alert, Cause
from gregoreo.facts.domain.checks.base import AlertTransition
from gregoreo.facts.domain.checks.decisions import AlertChanged, SeriesPhaseChanged
from gregoreo.facts.domain.checks.phases import SeriesPhase, Window
from gregoreo.facts.domain.labels import Labels
from tests.check_facts import (
    HOT_60,
    HOT_60_3S,
    HOT_60_3S_IDENTITY,
    HOT_60_10M,
    HOT_60_10M_IDENTITY,
    HOT_60_IDENTITY,
    HOT_65,
    HOT_65_IDENTITY,
)
from tests.shard_starts import TEMP_A, TEMP_B, Shard

OK, PENDING, FIRING = SeriesPhase.OK, SeriesPhase.PENDING, SeriesPhase.FIRING


@pytest.fixture
def shard(tmp_path: Path) -> Iterator[Shard]:
    with Shard(tmp_path) as shard:
        yield shard


def _phase(
    identity: str, before: SeriesPhase, after: SeriesPhase, window: tuple[int, int], series: int = 1
) -> SeriesPhaseChanged:
    name, _, version = identity.partition("@")
    return SeriesPhaseChanged(name, version, SeriesId(series), before, after, Window(*window))


def _opened(identity: str, series: int = 1) -> AlertChanged:
    name, _, version = identity.partition("@")
    ok, firing = Alert.State.OK, Alert.State.FIRING
    return AlertChanged(name, version, Labels(()), SeriesId(series), ok, firing)


def _agrees_after_a_restart(shard: Shard, definitions: Mapping[str, bytes]) -> None:
    """A start with the same config, twice: it owes the same, writes nothing, and no check is
    out, which one that decided otherwise than the log says would be."""
    owed, end = shard.owed(), shard.snapshot()
    for _ in range(2):
        shard.start(definitions)
        assert shard.owed() == owed
        assert shard.snapshot() == end
        assert shard.store.quarantined == ()
        assert shard.facts(CheckQuarantined) == []


def test_a_check_with_no_debounce_opens_at_the_next_sample_not_at_its_definition(
    shard: Shard,
) -> None:
    shard.start({})
    shard.sample(1_000, 62.0)
    shard.start({"hot": HOT_60})
    defined = shard.defined()
    assert shard.owed() == []
    [entry] = shard.audited(defined)
    assert isinstance(entry, CheckDefinedEntry)
    assert entry.defined.definition == HOT_60
    _agrees_after_a_restart(shard, {"hot": HOT_60})

    at = shard.sample(2_000, 62.0)
    firing = (HOT_60_IDENTITY, "firing", at, 2_000, 62.0, "a")
    assert shard.owed() == [firing]
    [told] = shard.store.owed
    assert isinstance(told, AlertTransition)
    assert told.cause is Cause.SAMPLE
    assert shard.decided(at) == [
        _phase(HOT_60_IDENTITY, OK, FIRING, (2_000, 1)),
        _opened(HOT_60_IDENTITY),
    ]
    _agrees_after_a_restart(shard, {"hot": HOT_60})


def test_a_value_from_before_the_definition_decides_nothing(shard: Shard) -> None:
    shard.start({})
    shard.sample(1_000, 62.0)
    shard.start({"hot": HOT_60})
    # A check that took the newest sample there was would have opened, and would close here.
    at = shard.sample(2_000, 59.0)
    assert shard.owed() == []
    assert shard.decided(at) == []
    assert [entry.lsn for entry in shard.store.audit()] == [shard.defined()]
    _agrees_after_a_restart(shard, {"hot": HOT_60})


def test_a_count_of_samples_starts_at_the_definition(shard: Shard) -> None:
    shard.start({})
    for at in range(1_000, 11_000, 1_000):
        shard.sample(at, 62.0)
    wanted = {"hot": HOT_60_3S}
    shard.start(wanted)
    assert shard.owed() == []
    _agrees_after_a_restart(shard, wanted)

    first = shard.sample(11_000, 61.0)
    assert shard.decided(first) == [_phase(HOT_60_3S_IDENTITY, OK, PENDING, (11_000, 1))]
    assert shard.owed() == []
    _agrees_after_a_restart(shard, wanted)

    second = shard.sample(12_000, 61.0)
    assert shard.decided(second) == []
    assert shard.owed() == []
    _agrees_after_a_restart(shard, wanted)

    third = shard.sample(13_000, 61.0)
    assert shard.decided(third) == [
        _phase(HOT_60_3S_IDENTITY, PENDING, FIRING, (11_000, 3)),
        _opened(HOT_60_3S_IDENTITY),
    ]
    assert shard.owed() == [(HOT_60_3S_IDENTITY, "firing", third, 13_000, 61.0, "a")]
    _agrees_after_a_restart(shard, wanted)


def test_a_duration_starts_at_the_first_sample_after_the_definition(shard: Shard) -> None:
    shard.start({})
    shard.sample(0, 62.0)
    shard.sample(3_600_000, 62.0)  # an hour over the threshold
    wanted = {"hot": HOT_60_10M}
    shard.start(wanted)
    first = shard.sample(3_600_001, 62.0)
    assert shard.decided(first) == [_phase(HOT_60_10M_IDENTITY, OK, PENDING, (3_600_001, 1))]
    assert shard.owed() == []
    _agrees_after_a_restart(shard, wanted)

    second = shard.sample(4_200_000, 62.0)  # 599,999 ms after the first
    assert shard.decided(second) == []
    assert shard.owed() == []
    _agrees_after_a_restart(shard, wanted)

    third = shard.sample(4_200_001, 62.0)  # 600,000
    assert shard.decided(third) == [
        _phase(HOT_60_10M_IDENTITY, PENDING, FIRING, (3_600_001, 3)),
        _opened(HOT_60_10M_IDENTITY),
    ]
    assert shard.owed() == [(HOT_60_10M_IDENTITY, "firing", third, 4_200_001, 62.0, "a")]
    _agrees_after_a_restart(shard, wanted)


@pytest.mark.parametrize("next_value", [66.0, 64.0], ids=["over the new one", "under the new one"])
def test_a_redefinition_closes_the_old_alert_and_opens_nothing(
    shard: Shard, next_value: float
) -> None:
    shard.start({"hot": HOT_60})
    first_defined = shard.defined()
    fired = shard.sample(1_000, 66.0)
    old = (HOT_60_IDENTITY, "firing", fired, 1_000, 66.0, "a")
    assert shard.owed() == [old]

    shard.start({"hot": HOT_65})
    redefined = shard.defined()
    # The closing takes the place of what the old version owed.
    closing = (HOT_60_IDENTITY, "closing", redefined)
    assert shard.owed() == [closing]
    [definition, ended] = shard.audited(redefined)
    assert isinstance(definition, CheckDefinedEntry)
    assert (definition.defined.definition, definition.context) == (HOT_65, (first_defined,))
    assert isinstance(ended, CheckRemovedEntry)
    assert f"{ended.check}@{ended.version}" == HOT_60_IDENTITY
    _agrees_after_a_restart(shard, {"hot": HOT_65})

    at = shard.sample(2_000, next_value)
    opened = (HOT_65_IDENTITY, "firing", at, 2_000, 66.0, "a")
    # The closing is owed until it is delivered, whether the new version ever fires or not.
    assert shard.owed() == ([closing, opened] if next_value > 65 else [closing])
    _agrees_after_a_restart(shard, {"hot": HOT_65})


def test_a_series_defined_after_the_check_is_followed_and_one_dropped_before_it_is_not(
    shard: Shard,
) -> None:
    shard.start({})
    shard.sample(1_000, 62.0)
    assert len(shard.store.drop_series(TEMP_A, "gone")) == 1
    shard.start({"hot": HOT_60})
    assert _followed(shard) == 0
    at = shard.sample(5_000, 62.0, TEMP_B)
    assert shard.owed() == [(HOT_60_IDENTITY, "firing", at, 5_000, 62.0, "b")]
    assert _followed(shard) == 1
    _agrees_after_a_restart(shard, {"hot": HOT_60})
    assert _followed(shard) == 1


def test_a_series_of_before_is_followed_from_the_definition_on(shard: Shard) -> None:
    """Every live series the matcher takes, before it has another sample, and no other."""
    shard.start({})
    for labels in (TEMP_A, {"__name__": "other", "host": "a"}, TEMP_B):
        shard.sample(1_000, 62.0, labels)
    shard.start({"hot": HOT_60})
    assert _followed(shard) == 2


def _followed(shard: Shard) -> int:
    """How many series `hot` follows: the count its section of a snapshot begins with."""
    [section] = shard.snapshot().checks.values()
    return int.from_bytes(section[:4], "little")


def test_a_definition_closes_what_it_replaces_though_no_alert_was_open(shard: Shard) -> None:
    """One closing for each version that ends, at the LSN of the fact that ends it."""
    shard.start({"hot": HOT_60})
    shard.sample(1_000, 59.0)
    shard.start({"hot": HOT_65})
    redefined = shard.defined()
    shard.start({})
    [removed] = [
        entry.lsn
        for entry in shard.store.audit()
        if isinstance(entry, CheckRemovedEntry) and entry.lsn > redefined
    ]
    assert shard.owed() == [
        (HOT_60_IDENTITY, "closing", redefined),
        (HOT_65_IDENTITY, "closing", removed),
    ]
    assert len(shard.facts(CheckDefined)) == 2
    _agrees_after_a_restart(shard, {})
