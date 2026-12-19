"""The one way `deliver`'s machines change state: `step` over a table (ADR 0048).

Each machine's states, events and transitions live in the class whose state
they are (`Deliverer.State`, `Journal.Tail`, ADR 0066): a reader finds the
lifecycle where the object is. Only what both share sits here: `step`, and
the refusal it raises. A pair the table has no row for is refused, never
ignored, so a caller that would move a machine illegally learns it at once
and changes nothing. The tables are drawn in
gregoreo/deliver/docs/lifecycle.md.
"""

from collections.abc import Mapping


class IllegalTransition(ValueError):
    """A state and an event the machine's table has no row for."""


def step[S, E](table: Mapping[tuple[S, E], S], state: S, event: E) -> S:
    """The state `event` moves `state` to, by `table`; `IllegalTransition` if none."""
    try:
        return table[(state, event)]
    except KeyError:
        raise IllegalTransition(f"no transition from {state} on {event}") from None
