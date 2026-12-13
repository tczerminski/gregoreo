"""How long a check waits before it believes a change: the debounce.

A debounce is a value that names its own measure. Options considered:

- Two keyword arguments (`for_samples`, `for_duration`), at most one set:
  the "exactly one of" rule then has to be checked by hand, and a check
  carrying both or neither is a state the type allows.
- One int whose unit depends on a sibling flag: the number alone says
  nothing, and a reader has to look elsewhere to learn if 3 means 3 samples
  or 3 ms.
- A sum type (chosen): `Samples(3)` and `Duration(30_000)` cannot be mixed
  up, each refuses its own invalid values, and a new measure later is one
  more member of the union, which `match` statements must then handle.

"No wait" is not a third member: it is `None` at the place that takes a
debounce. A zero count or zero duration would be a number that means "skip
this", and every consumer would have to remember to test for it; `None`
makes the absence explicit and keeps both values strictly positive.
"""

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Samples:
    """Wait for `n` samples in a row."""

    n: int

    def __post_init__(self) -> None:
        if self.n < 1:
            raise ValueError("a sample count must be at least 1")


@dataclass(frozen=True, slots=True)
class Duration:
    """Wait for `ms` milliseconds of data time (between sample timestamps)."""

    ms: int

    def __post_init__(self) -> None:
        if self.ms < 1:
            raise ValueError("a duration must be at least 1 ms")


type Debounce = Samples | Duration
