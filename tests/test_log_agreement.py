"""Whatever a start refuses, `verify` refuses: over a sweep of damage.

A start reads the hot tail and trusts the manifest for every older segment; `verify`
reads all of the log. So `verify` may know more, never less: an operator whose `ingest`
will not start asks it what is wrong, and "the log is sound" is then a lie. Each file of
a log is taken away, shortened by each count of its last records, exchanged with each
other file, and replaced by the same file of another log; and the catalog loses each of
its records alone. All before the read: a file that goes during a start is refused by that
start alone (tests/test_log_refusals.py, "gone under the lock").

What only `verify` refuses, and what neither can, are listed whole below, each with its
reason: a new line in either is a decision.
"""

import itertools
from collections.abc import Iterator

import pytest

from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.open_log import LogNotCreated
from gregoreo.facts.infrastructure.segments import base_of, compacted_name, segment_name
from gregoreo.facts.infrastructure.wal import WALCorrupted
from gregoreo.verify import verify_log
from tests.medium_tools import files, generations
from tests.small_logs import (
    NEVER,
    OTHER,
    Aged,
    Clock,
    aged,
    rolling,
    shorten,
    store_on,
    without_record,
)
from tests.stores import copied

type Damage = tuple[str, str]  # the file, what was done to it


def _damaged(m: MemoryMedium, other: MemoryMedium) -> Iterator[tuple[Damage, MemoryMedium]]:
    assert m.names() == other.names()
    for name in m.names():
        gone = copied(m)
        gone.delete(name)
        yield (name, "gone"), gone
        for lost in range(1, len(m.content(name)) + 1):
            short = copied(m)
            shorten(short, name, lost)
            yield (name, f"short by {lost}"), short
        replaced = copied(m)
        replaced.replace(name, other.content(name), base_of(name))
        yield (name, "another log's"), replaced
    # An entry of the catalog alone, whichever segment holds what it names.
    [catalog] = generations(m)
    for at in range(len(m.content(catalog)) - 1):
        lacking = copied(m)
        without_record(lacking, catalog, at)
        yield (catalog, f"without record {at}"), lacking
    for a, b in itertools.combinations(m.names(), 2):
        swapped = copied(m)
        swapped.replace(a, m.content(b), base_of(a))
        swapped.replace(b, m.content(a), base_of(b))
        yield (a, f"exchanged with {b}"), swapped


def _starts(m: MemoryMedium) -> bool:
    """Whether a store opens on the log, as `ingest` opens it; a refusal changes nothing."""
    before = files(m)
    try:
        store_on(m, Clock(0), ttl=NEVER).close()
    except WALCorrupted:
        assert files(m) == before
        return False
    return True


def _verifies(m: MemoryMedium) -> bool:
    before = files(m)
    try:
        verify_log(m, None)
    except WALCorrupted, LogNotCreated:
        return False
    finally:
        assert files(m) == before
    return True


def _short(name: str, counts: range) -> set[Damage]:
    return {(name, f"short by {n}") for n in counts}


def _cut_roll(log: Aged, unfinished: int) -> Aged:
    """The log as a crash after the first record of its last roll leaves it."""
    name = segment_name(unfinished)
    log.medium.replace(name, log.medium.content(name)[:1], unfinished)
    return log


@pytest.mark.parametrize("cut_roll", [False, True], ids=["whole", "a roll cut short"])
def test_verify_refuses_whatever_a_start_refuses(*, cut_roll: bool) -> None:
    if cut_roll:
        log, unfinished = rolling()
        _cut_roll(log, unfinished)
        other = _cut_roll(*rolling(OTHER))
        last = segment_name(unfinished)
    else:
        log, other = aged(), aged(OTHER)
        last = segment_name(log.active)
    m = log.medium
    only_a_start: list[Damage] = []
    only_verify: set[Damage] = set()
    neither: set[Damage] = set()
    for damage, damaged in _damaged(m, other.medium):
        verified = _verifies(damaged)
        if _starts(damaged):
            (neither if verified else only_verify).add(damage)
            if verified:
                assert _verifies(damaged), f"{damage}: refused once started"
        elif verified:
            only_a_start.append(damage)
    assert only_a_start == []
    # A start does not read a segment older than the hot tail: it checks its name, form
    # and size against the manifest. The other log's file is as long, and so is another
    # segment of the same form, now and then.
    older = [compacted_name(log.older[0]), *(segment_name(s) for s in log.older[1:])]
    assert only_verify == {
        *((name, "another log's") for name in older),
        *(
            (a, f"exchanged with {b}")
            for a, b in itertools.combinations(older[1:], 2)
            if m.size(a) == m.size(b)
        ),
    }
    # The newest segment ends the log, and nothing after it says where: its last sample
    # lost is a log that never had it. The definition before that one is in the catalog,
    # which says so once it is lost. Of a segment that a roll began, nothing is missed.
    lost_unseen = (
        {(last, "gone"), *_short(last, range(1, len(m.content(last)) + 1))}
        if cut_roll
        else _short(last, range(1, 2))
    )
    assert neither == {
        # The audit may be behind the log. A start writes again what the hot tail decided;
        # an entry of an older segment stays lost, unseen: a start does not read that
        # segment, and `verify` does not derive the audit again.
        *_short(AUDIT, range(1, len(m.content(AUDIT)))),
        # The catalog may be behind by the active segment's definition.
        *_short(log.catalog, range(1, 2)),
        *lost_unseen,
    }
