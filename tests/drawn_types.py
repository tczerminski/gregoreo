"""Drawn arguments match their annotations: a runtime check on every `@given`
test and every state machine rule.

mypy checks a `@given` test's body against its parameters' annotations, and
nothing checks the strategies against them: `@given(st.integers())` feeding a
parameter annotated `Labels` type-checks, runs, and every line after it reasons
about a value of the wrong type. The annotation lies, and the strict type gate
(ADR 0068) is no gate for what the strategies produce. So each drawn argument
is compared with its parameter's annotation before the test or the rule runs,
and a mismatch fails it with `DrawnTypeMismatch`, naming the function, the
parameter, the annotation and the drawn value's type.

Two ways in:

- `@given` tests: tests/conftest.py hands every collected test function to
  `check_drawn_types`, once (the items of a parametrized test share one). It
  wraps the test's `hypothesis.inner_test`, which Hypothesis reads on every
  run, so explicit `@example`s are checked too. The `HypothesisHandle`
  docstring says "Downstream users can reassign its attributes to insert
  custom logic into the execution of each case"; the reference ("Custom
  function execution") offers it to authors of test runner extensions and
  calls it not recommended for end users. The conftest is such an extension.
  What an upgrade could break is the two names `.hypothesis` and
  `.inner_test`; every scenario in tests/test_drawn_types.py would then fail.
  The drawn parameters are the inner function's parameters that the outer one
  no longer has: Hypothesis removes the ones it supplies from the signature
  pytest sees. Fixtures and `parametrize` arguments are not checked: pytest,
  not a strategy, supplies them.
- State machines: this module's `rule` and `initialize`, which every
  `RuleBasedStateMachine` in tests/ imports instead of Hypothesis' own. Each
  wraps the function with the same check and hands it to Hypothesis'
  decorator; the drawn parameters are the strategies' names. Hypothesis has no
  public place to wrap a rule once it is made, so the wrap comes first. A
  rule a test calls directly (`machine.append(x)`) is checked too, positional
  arguments bound by the signature.

The annotations are read with `typing.get_type_hints` on every call (Python
3.14 evaluates them lazily, closures included). Measured in the dev container
(Python 3.14.11) on a function of three annotated parameters (`int`, a
one-element `list[tuple[int, float]]`, `Labels | None`): 7.6 to 7.8 µs for
`get_type_hints`, 16.4 to 16.6 µs for the whole check, a call; an example
takes milliseconds. Every annotation of the function is
evaluated, a fixture's or a `parametrize` argument's too, though only the
drawn ones are compared: a name it cannot resolve, such as a type imported
only under `TYPE_CHECKING`, fails that test with a `NameError`, whichever
parameter it annotates. Read at collection, it stopped the whole session and
named no test; reading only the drawn names would take an evaluation per
name, more code than the case is worth.

Options were typeguard's `check_type` (a dependency, for the few forms below
it would add); a mypy plugin; or this: under a hundred lines of the standard
library, and the forms the suite's annotations use. A function hook on
`given` sees the keywords and the strategies' inferred types and can type the
decorator from them (probed: it catches `st.text()` for `n: int`). Not
chosen: it must rebuild the wanted signature for `self`, fixtures,
`parametrize` arguments and positional strategies; a lie inside a container
reaches it as `SearchStrategy[list[Any]]` (`given` takes `SearchStrategy[Any]`,
so the element type is lost) and passes, as any strategy typed `Any` does; a
machine's rules need a second hook; and it binds the suite to mypy's plugin
API.

What `matches` checks, exactly:

- a class by `isinstance`, an `int` accepted for a `float` (PEP 484), as mypy
  accepts it;
- `None`, as its class (`NoneType`, which `get_type_hints` and a union hand
  over) or as itself (which `list[None]` keeps); a union (`X | Y`,
  `Optional[X]`) when any member matches;
- `Literal[...]` by value and exact type (`True` is not `Literal[1]`);
- a `NewType` by its supertype: at run time a `SeriesId` is an `int`, so a
  plain `int` drawn for it passes (what is caught is `str` for `SeriesId`);
- a `type` alias statement by its value;
- the elements under a generic of `builtins`, `collections.abc` or
  `collections` (`OrderedDict`, `defaultdict`, `deque`, `Counter`), whose
  arguments are its elements, by the value's kind: `tuple[X, Y]` by length
  and position, `tuple[X, ...]` each element; a list, tuple, set, frozenset,
  deque or dict value under a one-argument generic (`list[int]`,
  `Sequence[int]`, `Collection[int]`, `Counter[str]`) each element, which for
  a dict is each key, what iterating it yields; a dict value under a
  two-argument one (`dict[str, int]`, `Mapping[str, int]`) each key and value;
- any other value under a generic by the origin only: a `str` under
  `Sequence[int]`, any callable under `Callable[[int], str]`, any class under
  `type[X]`; and any generic class of another module (the suite's own) by
  its origin only, since its arguments need not be
  its elements (`class TwinList[T](list[tuple[T, T]])`).

`Any` passes. Any other form (`Never`, `LiteralString`, a type variable) is
refused with a `TypeError` that names it, so a new form is added here, not
silently passed. A protocol is checked by `isinstance`: only a
runtime-checkable one can be, another raises Python's own `TypeError`.

Not checked:

- a `@given` test that is not collected, such as one defined and called
  inside another test's body (tests/test_compactor.py has one): conftest
  never sees it, unless that test hands it to `check_drawn_types` itself;
- `tuple[()]`, which reads as a bare `tuple` (no arguments either way), so
  any tuple passes;
- a parameter with no annotation.
"""

import functools
import inspect
import reprlib
import typing
from annotationlib import Format
from collections import deque
from collections.abc import Callable, Collection
from typing import Any, Literal, NewType, TypeAliasType, Union

from hypothesis import stateful


class DrawnTypeMismatch(TypeError):
    """A drawn argument that does not match its parameter's annotation."""


def matches(value: object, annotation: object) -> bool:
    """Whether `value` is of the type `annotation` describes, as the module says."""
    if annotation is Any:
        return True
    if annotation is None:
        return value is None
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
    if not isinstance(value, (float, int) if cls is float else cls):
        return False
    # The elements, chosen by the value's kind; any other value by its origin
    # alone (above). Only where the arguments are the elements: a generic
    # class of another module may mean anything by them, and refusing an
    # honest draw is as wrong as passing a lie. `isinstance(value, tuple)`
    # beside `cls is tuple` is implied by the check above; it is there for mypy.
    if cls.__module__ not in {"builtins", "collections.abc", "collections"}:
        return True
    if cls is tuple and isinstance(value, tuple) and arguments:
        if arguments[-1] is Ellipsis:
            return all(matches(element, arguments[0]) for element in value)
        return len(value) == len(arguments) and all(
            matches(value[at], argument) for at, argument in enumerate(arguments)
        )
    if isinstance(value, list | tuple | set | frozenset | deque | dict) and len(arguments) == 1:
        return all(matches(element, arguments[0]) for element in value)
    if isinstance(value, dict) and len(arguments) == 2:
        return all(
            matches(key, arguments[0]) and matches(item, arguments[1])
            for key, item in value.items()
        )
    return True


def checking(function: Callable[..., Any], drawn: Collection[str]) -> Callable[..., Any]:
    """`function`, checking the arguments named in `drawn` against their
    annotations before each call."""
    # Names only, here and in `check_drawn_types`: by default `inspect.signature`
    # evaluates the annotations, and one that cannot be resolved would raise
    # when the test is collected, not when it runs.
    signature = inspect.signature(function, annotation_format=Format.FORWARDREF)

    @functools.wraps(function)
    def checked(*arguments: object, **keywords: object) -> object:
        hints = typing.get_type_hints(function)
        for name, value in signature.bind(*arguments, **keywords).arguments.items():
            if name in drawn and name in hints and not matches(value, hints[name]):
                raise DrawnTypeMismatch(
                    f"{function.__qualname__}: drawn {name}={reprlib.repr(value)} is "
                    f"{type(value).__qualname__}, annotated {hints[name]!r}"
                )
        return function(*arguments, **keywords)

    return checked


def check_drawn_types(test: Callable[..., object]) -> None:
    """Make `test`, if it is a `@given` test, check each drawn argument
    against its annotation before every example; anything else is left alone.

    Called once per test function: a second call would check twice.
    """
    handle = getattr(test, "hypothesis", None)
    if handle is None:
        return
    inner = handle.inner_test
    drawn = (
        inspect.signature(inner, annotation_format=Format.FORWARDREF).parameters.keys()
        - inspect.signature(test, annotation_format=Format.FORWARDREF).parameters
    )
    handle.inner_test = checking(inner, drawn)


def rule(**arguments: Any) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Hypothesis' `rule`, its function checked: the strategies' names are
    the drawn parameters (`target` and `targets`, which name bundles, are no
    parameter's)."""

    def decorate(function: Callable[..., Any]) -> Callable[..., Any]:
        # Typed here: Hypothesis' overloads give a call with a keyword
        # dictionary an untyped decorator.
        hypothesis_rule: Callable[[Callable[..., Any]], Callable[..., Any]] = stateful.rule(
            **arguments
        )
        return hypothesis_rule(checking(function, arguments))

    return decorate


def initialize(**arguments: Any) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Hypothesis' `initialize`, its function checked, as `rule`."""

    def decorate(function: Callable[..., Any]) -> Callable[..., Any]:
        hypothesis_initialize: Callable[[Callable[..., Any]], Callable[..., Any]] = (
            stateful.initialize(**arguments)
        )
        return hypothesis_initialize(checking(function, arguments))

    return decorate
