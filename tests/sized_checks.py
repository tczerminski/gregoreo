"""Checks whose definitions have a wanted size, for what depends on how many fit one record."""

import itertools
from collections.abc import Callable

from gregoreo.facts.domain.checks import Check, canonical

type Matcher = dict[str, str]


def matcher_for(size: int, check: Callable[[Matcher], Check]) -> Matcher:
    """The matcher with which the definition of `check` has exactly `size` bytes: `up`, and as
    few labels as hold the padding, at most 255 bytes each."""

    def _with(labels: Matcher) -> Matcher:
        return {"__name__": "up", **labels}

    for count in itertools.count(1):
        names = [f"l{n:03}" for n in range(count)]
        room = size - len(canonical(check(_with(dict.fromkeys(names, "")))))
        assert room >= 0, f"no definition here is as short as {size} bytes"
        if room <= count * 255:
            each, over = divmod(room, count)
            return _with({name: "x" * (each + (n < over)) for n, name in enumerate(names)})
    raise AssertionError("unreachable")


def sized(name: str, size: int, threshold: float = 0.5) -> Check:
    check = Check(
        name, matcher_for(size, lambda matcher: Check(name, matcher, threshold)), threshold
    )
    assert len(canonical(check)) == size
    return check


def matcher_of(check: Check) -> Matcher:
    matcher: Matcher = check.definition()["matcher"]
    return matcher
