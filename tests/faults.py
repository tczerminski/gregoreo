"""A failure at every write, as SQLite's test harness does it (docs/adr/0024).

SQLite runs its tests again and again through a VFS that fails the 1st,
2nd, 3rd, ... I/O operation, and after each checks that the database is
still consistent. This is the same loop over `MemoryMedium`: a scenario is
run on a fresh medium that fails at write 1, then 2, and so on, and after
each failure `check` looks at what a restart would see.
"""

from collections.abc import Callable

from gregoreo.facts.infrastructure.medium import MemoryMedium, SimulatedCrash


def for_each_failure(
    scenario: Callable[[MemoryMedium], object],
    check: Callable[[MemoryMedium], None],
    *,
    torn: bool = True,
    deletes: bool = False,
) -> int:
    """Run `scenario` on a fresh medium failing at write 1, 2, 3, ... (clean, and torn if
    `torn`), each time calling `check` on the crashed medium, until the scenario completes
    without reaching the failure; then `check` once more. Returns the number of writes.

    With `deletes`, a file deleted is a write too (MemoryMedium.fail_after)."""
    # Why a fresh medium per run rather than one medium and a rewind: a
    # scenario may keep state between writes (an open handle, a cache), and
    # only a fresh start guarantees run n sees exactly n - 1 durable writes.
    # The cost is running the scenario O(writes) times, fine for scenarios of
    # tens of writes; a scenario of thousands should be cut down instead.
    #
    # Why counting stops at the first run that completes: the scenario is
    # deterministic, so it made exactly n - 1 writes, and every one of them
    # has had its failure.
    n = 1
    while True:
        for torn_write in (False, True) if torn else (False,):
            medium = MemoryMedium()
            medium.fail_after(n, torn=torn_write, deletes=deletes)
            try:
                scenario(medium)
            except SimulatedCrash:
                pass
            else:
                if not medium.failure_pending:
                    # The failure fired and the scenario still completed: it
                    # caught the crash. A write after it would already have
                    # raised (the medium is dead), but a scenario that just
                    # returns would pass as "completed" and stop the loop
                    # early, before its later writes had their failures.
                    raise AssertionError(f"scenario swallowed SimulatedCrash at write {n}")
                _check(check, medium.crash(), f"after all {n - 1} writes")
                return n - 1
            kind = "a torn" if torn_write else "a clean"
            _check(check, medium.crash(), f"after {kind} failure at write {n}")
        n += 1


def _check(check: Callable[[MemoryMedium], None], medium: MemoryMedium, when: str) -> None:
    # Which write broke the invariant is the one thing a failing check can't
    # tell by itself; say it in the message, keeping the original as the cause.
    try:
        check(medium)
    except AssertionError as error:
        raise AssertionError(f"{when}: {error}") from error
