"""Definitions of the greatest size there may be, over the life of a log.

Four of them are as large as a record. So a snapshot of six is cut into several payloads, a
cut goes through a definition, and each segment, which begins with all of them, is mostly
that. One check is removed and one gets another definition, while the log rolls, is compacted
and forgets. Every check fires, so what is told and owed is there too.
"""

from collections import Counter

from gregoreo.facts.domain.checks import Check, canonical
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.verify import verify_log
from tests.definitions_kept import Kept
from tests.medium_tools import files, segments
from tests.owed_tools import handed_on, in_store
from tests.stores import compact_inline, copied, open_test_store, whole_records
from tests.test_retention import Clock

GREATEST = 16_384
TTL = 1_000


def _check(name: str, threshold: float, matcher: dict[str, str]) -> Check:
    return Check(name, matcher, threshold, independent_by=["host"])


def _matcher() -> dict[str, str]:
    """What makes up the size: labels of 4 bytes, and values of at most 255. The names of the
    checks are as long as each other, and so are the thresholds."""
    labels = {f"l{n:03}": "" for n in range(70)}
    each, over = divmod(GREATEST - len(canonical(_check("a", 0.5, labels))), len(labels))
    return {label: "x" * (each + (n < over)) for n, label in enumerate(labels)}


MATCHER = _matcher()


def _greatest(name: str, threshold: float) -> Check:
    check = _check(name, threshold, MATCHER)
    assert len(canonical(check)) == GREATEST
    return check


def test_definitions_of_the_greatest_size_last_over_rolls_compaction_and_retention() -> None:
    medium, clock = MemoryMedium(), Clock(1_000_000)
    config = dict.fromkeys("abcdef", 0.5)

    def _opened(on: MemoryMedium) -> TimeSeriesStore:
        checks = [_greatest(*one) for one in config.items()]
        return open_test_store(on, checks, None, clock, segment_size=1, retention=Retention(TTL))

    seen: Counter[str] = Counter()

    def _lives_on() -> None:
        """Rolls at each sample, lets a segment be compacted, and then all but the newest go."""
        with _opened(medium) as store:
            for step in (1, 1, 1, TTL, 1, 1):
                clock.now += step
                store.append({**MATCHER, "host": "a"}, clock.now, 1.0)
                store.roll_and_retain()
                seen["compactions"] += compact_inline(store) is not None
            owed, problems = in_store(store), store.problems()
        before = files(medium)
        with _opened(medium) as store:
            assert (in_store(store), store.problems()) == (owed, problems)
        assert files(medium) == before, "a start with the checks in force wrote"
        verify_log(copied(medium), None)
        kept = Kept.of(medium)
        assert kept.in_force == kept.in_force_by_audit
        assert {name: canonical(_greatest(name, held)) for name, held in config.items()} == {
            name: entry.event.definition for name, entry in kept.in_force.items()
        }
        assert handed_on(copied(medium)) == owed
        assert {name.check for name in owed if name.group is not None} == config.keys()
        seen["definitions the log has forgotten"] += sum(
            entry.lsn < kept.first.lsn for entry in kept.in_force.values()
        )
        newest = whole_records(medium, segments(medium)[-1])
        assert sum(kind == RecordType.SNAPSHOT for _, kind, _ in newest) > 1

    _lives_on()
    del config["c"]
    _lives_on()
    config["e"] = 0.6
    _lives_on()
    assert seen["compactions"] >= 3
    assert seen["definitions the log has forgotten"] >= 6 + 5 + 5
