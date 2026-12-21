"""Drawn arguments match their annotations: a runtime check on every `@given` test.

The interface only; the check is still to be written.
"""

from collections.abc import Callable


class DrawnTypeMismatch(TypeError):
    """A drawn argument that does not match its parameter's annotation."""


def matches(value: object, annotation: object) -> bool:  # noqa: ARG001
    """Whether `value` is of the type `annotation` describes."""
    return True


def check_drawn_types(test: Callable[..., object]) -> None:
    """Make `test`, if it is a `@given` test, check each drawn argument
    against its annotation before every example; anything else is left alone."""
