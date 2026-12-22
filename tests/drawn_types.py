"""Drawn arguments match their annotations: a runtime check on every `@given` test.

mypy checks a `@given` test's body against its parameters' annotations, and
nothing checks the strategies against them: `@given(st.integers())` feeding a
parameter annotated `Labels` type-checks, runs, and every line after it reasons
about a value of the wrong type. The annotation lies, and the strict type gate
(ADR 0068) is no gate for what the strategies produce. So tests/conftest.py
hands every collected `@given` test to `check_drawn_types`, which wraps the
test's inner function: before each example runs, each drawn argument is
compared with its parameter's annotation, and a mismatch fails the test with
`DrawnTypeMismatch`, naming the test, the parameter, the annotation and the
drawn value's type.

How it hooks. Hypothesis documents `test.hypothesis.inner_test` as the place
for "custom logic in the execution of each case" and reads it on every run;
the wrapper goes there, once per test function (conftest passes each function
once, however many items it makes). Explicit `@example`s run through the same
inner function, so they are checked too. The drawn parameters are the inner
function's parameters that the outer one no longer has: Hypothesis removes
the ones it supplies from the signature pytest sees. Fixtures and
`parametrize` arguments are not checked: pytest, not a strategy, supplies them.
The annotations are read once, at collection, with `typing.get_type_hints`
(Python 3.14 evaluates them lazily, closures included); a name it cannot
resolve is a collection error, not a test that checks nothing.

Options were typeguard's `check_type` (a dependency, for the few forms below
it would add), a mypy plugin reading strategies' inferred types (no mypy hook
sees `given`'s keywords against the decorated signature), or this: about
eighty lines of the standard library, and the forms the suite's annotations
use.

What `matches` checks, exactly:

- a class by `isinstance`, with PEP 484's numeric promotions (an `int` is a
  `float`, an `int` or a `float` a `complex`), as mypy accepts them;
- `None` as `NoneType`, the class the annotation readers hand over; a union
  (`X | Y`, `Optional[X]`) when any member matches;
- `Literal[...]` by value and exact type (`True` is not `Literal[1]`);
- a `NewType` by its supertype: at run time a `SeriesId` is an `int`, so a
  plain `int` drawn for it passes (what is caught is `str` for `SeriesId`);
- a `type` alias statement by its value;
- `tuple`, `list`, `set`, `frozenset` and `dict` with their elements, each
  element by these same rules (`tuple[int, str]` by length and position);
- any other parameterized generic by its origin only (`Sequence[int]` is
  any sequence, `Callable[[int], str]` any callable, `type[X]` any class).

Not checked, and passed: `Any`; type variables and parameter specs; protocols
(`typing.is_protocol`), runtime-checkable or not. Any other form (`Never`,
`LiteralString`, `Self`) is refused with a `TypeError` that names it, so a new
form is added here, not silently passed.

Out of reach: the rules of a `RuleBasedStateMachine`. Hypothesis calls a
rule's function, captured by `@rule` when the class is made, with no public
place to wrap it; a rule's arguments are checked only by mypy, as before.
"""

import functools
import inspect
import reprlib
import typing
from collections.abc import Callable
from typing import Any, Literal, NewType, ParamSpec, TypeAliasType, TypeVar, Union

import hypothesis.stateful


class DrawnTypeMismatch(TypeError):
    """A drawn argument that does not match its parameter's annotation."""


# PEP 484: "when an argument is annotated as having type float, an argument
# of type int is acceptable; similar, for an argument annotated as having
# type complex, arguments of type float or int are acceptable".
PROMOTIONS: dict[type, tuple[type, ...]] = {
    float: (float, int),
    complex: (complex, float, int),
}


def matches(value: object, annotation: object) -> bool:
    """Whether `value` is of the type `annotation` describes, as the module says."""
    if annotation is Any or isinstance(annotation, TypeVar | ParamSpec):
        return True
    if isinstance(annotation, NewType):
        return matches(value, annotation.__supertype__)
    if isinstance(annotation, TypeAliasType):
        return matches(value, annotation.__value__)
    origin = typing.get_origin(annotation)
    arguments = typing.get_args(annotation)
    if origin is Union:
        return any(matches(value, member) for member in arguments)
    if origin is Literal:
        return any(type(value) is type(member) and value == member for member in arguments)
    cls = annotation if origin is None else origin
    if not isinstance(cls, type):
        raise TypeError(f"cannot check a drawn argument against {annotation!r}")
    if typing.is_protocol(cls):
        return True
    if not isinstance(value, PROMOTIONS.get(cls, cls)):
        return False
    # The elements of the builtin containers, by the same rules; any other
    # generic by its origin alone (above).
    if not arguments:
        return True
    if isinstance(value, tuple) and cls is tuple:
        if arguments[-1] is Ellipsis:
            return all(matches(element, arguments[0]) for element in value)
        return len(value) == len(arguments) and all(map(matches, value, arguments, strict=True))
    if isinstance(value, list | set | frozenset) and cls in {list, set, frozenset}:
        return all(matches(element, arguments[0]) for element in value)
    if isinstance(value, dict) and cls is dict:
        return all(
            matches(key, arguments[0]) and matches(item, arguments[1])
            for key, item in value.items()
        )
    return True


def check_drawn_types(test: Callable[..., object]) -> None:
    """Make `test`, if it is a `@given` test, check each drawn argument
    against its annotation before every example; anything else is left alone.

    Called once per test function: a second call would check twice.
    """
    handle = getattr(test, "hypothesis", None)
    if handle is None:
        return
    inner = handle.inner_test
    drawn = inspect.signature(inner).parameters.keys() - inspect.signature(test).parameters
    hints = typing.get_type_hints(inner)
    annotations = {name: hints[name] for name in drawn if name in hints}

    @functools.wraps(inner)
    def checked(*arguments: object, **drawn_and_supplied: object) -> object:
        for name, annotation in annotations.items():
            value = drawn_and_supplied[name]
            if not matches(value, annotation):
                raise DrawnTypeMismatch(
                    f"{inner.__qualname__}: drawn {name}={reprlib.repr(value)} is "
                    f"{type(value).__qualname__}, annotated {annotation!r}"
                )
        return inner(*arguments, **drawn_and_supplied)

    handle.inner_test = checked


# The interface of the checked state machine decorators, not checking yet.
rule = hypothesis.stateful.rule
initialize = hypothesis.stateful.initialize
