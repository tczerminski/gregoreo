"""Drawn arguments match their annotations (tests/drawn_types.py).

Each scenario builds a `@given` test, hands it to `check_drawn_types` as
tests/conftest.py does with every collected test, and runs it. The inner
tests keep no example database: their failures are the expected outcome,
not inputs to replay.
"""

from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any, Literal, LiteralString, Never, Optional, Protocol, TypeVar

import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.domain.series import SeriesId
from tests.drawn_types import DrawnTypeMismatch, check_drawn_types, matches

T = TypeVar("T")

type Pairs = tuple[tuple[str, str], ...]


class Sized(Protocol):
    def __len__(self) -> int: ...


quiet = settings(database=None, max_examples=5)


def checked[F: Callable[..., None]](test: F) -> F:
    check_drawn_types(test)
    return test


# --- Through a test: what passes, what fails, and the message ---------------


def test_a_matching_draw_passes() -> None:
    seen: list[int] = []

    @checked
    @quiet
    @given(n=st.integers())
    def draws(n: int) -> None:
        seen.append(n)

    draws()
    assert seen


def test_a_class_mismatch_fails_naming_the_parameter_annotation_and_drawn_type() -> None:
    @checked
    @quiet
    @given(labels=st.tuples(st.text(), st.text()))
    def draws(labels: Labels) -> None:
        pass

    with pytest.raises(DrawnTypeMismatch) as raised:
        draws()
    message = str(raised.value)
    assert "draws" in message
    assert "drawn labels=" in message
    assert "is tuple" in message
    assert "Labels" in message


def test_a_newtype_mismatch_fails() -> None:
    @checked
    @quiet
    @given(series=st.text())
    def draws(series: SeriesId) -> None:
        pass

    with pytest.raises(DrawnTypeMismatch, match=r"drawn series=.* is str, annotated .*SeriesId"):
        draws()


def test_a_newtype_is_checked_by_its_supertype_so_a_plain_int_passes() -> None:
    # At run time a SeriesId is an int: the hook cannot tell them apart.
    @checked
    @quiet
    @given(series=st.integers())
    def draws(series: SeriesId) -> None:
        pass

    draws()


def test_an_optional_takes_none_and_its_type_and_refuses_another() -> None:
    @checked
    @quiet
    @given(n=st.none() | st.integers())
    def draws(n: int | None) -> None:
        pass

    @checked
    @quiet
    @given(n=st.text())
    def lies(n: Optional[int]) -> None:  # noqa: UP045 - the spelling under test
        pass

    draws()
    with pytest.raises(DrawnTypeMismatch, match="drawn n="):
        lies()


def test_a_union_refuses_a_type_outside_it() -> None:
    @checked
    @quiet
    @given(n=st.floats(allow_nan=False))
    def draws(n: int | str) -> None:
        pass

    with pytest.raises(DrawnTypeMismatch, match="is float"):
        draws()


def test_a_parameter_without_an_annotation_is_not_checked() -> None:
    # mypy's strict mode refuses an unannotated parameter; the hook must
    # still pass it rather than fail on a missing hint.
    @checked
    @quiet
    @given(n=st.text(), m=st.integers())
    def draws(n, m: int) -> None:  # type: ignore[no-untyped-def]
        pass

    draws()


def test_positional_strategies_are_checked_too() -> None:
    @checked
    @quiet
    @given(st.text())
    def draws(n: int) -> None:
        pass

    with pytest.raises(DrawnTypeMismatch, match="drawn n="):
        draws()


def test_an_explicit_example_is_checked_too() -> None:
    @checked
    @quiet
    @example(n="not an int")
    @given(n=st.integers())
    def draws(n: int) -> None:
        pass

    with pytest.raises(DrawnTypeMismatch, match=r"drawn n='not an int' is str"):
        draws()


def test_supplied_arguments_are_not_checked_and_drawn_ones_beside_them_are() -> None:
    # pytest passes fixtures and parametrize arguments as keywords, as here;
    # a strategy does not produce them, so their annotations are not the hook's.
    @checked
    @quiet
    @given(n=st.integers())
    def draws(tmp_path: str, n: int) -> None:
        pass

    @checked
    @quiet
    @given(n=st.text())
    def lies(tmp_path: Path, n: int) -> None:
        pass

    draws(tmp_path=Path("/not/a/str"))
    with pytest.raises(DrawnTypeMismatch, match="drawn n=") as raised:
        lies(tmp_path=Path("/fine"))
    assert "tmp_path" not in str(raised.value)


class TestMethods:
    @quiet
    @given(n=st.text())
    def lies(self, n: int) -> None:
        pass

    def test_a_method_is_checked_and_self_is_not(self) -> None:
        check_drawn_types(TestMethods.lies)
        with pytest.raises(DrawnTypeMismatch, match=r"TestMethods\.lies: drawn n="):
            self.lies()


def test_anything_but_a_given_test_is_left_alone() -> None:
    def plain(n: int) -> int:
        return n

    check_drawn_types(plain)
    assert plain(3) == 3


# --- The suite: tests/conftest.py checks every collected @given test ---------


@given(n=st.integers())
def test_collected_given_test(n: int) -> None:
    assert isinstance(n, int)


def test_the_suite_checks_every_collected_given_test() -> None:
    handle = getattr(test_collected_given_test, "hypothesis", None)
    assert handle is not None
    with pytest.raises(DrawnTypeMismatch, match="drawn n="):
        handle.inner_test(n="not an int")


# --- matches: each form of annotation ----------------------------------------


@pytest.mark.parametrize(
    ("value", "annotation", "expected"),
    [
        # classes, and PEP 484's numeric promotions
        (1, int, True),
        ("1", int, False),
        (True, int, True),
        (1, float, True),
        (1.5, float, True),
        ("1.5", float, False),
        (1, complex, True),
        (1.5, complex, True),
        (1j, complex, True),
        (1.5, int, False),
        (Labels.of({"a": "b"}), Labels, True),
        ((("a", "b"),), Labels, False),
        # None: typing.get_type_hints and get_args hand over its class,
        # NoneType, never None itself
        (None, type(None), True),
        (0, type(None), False),
        # unions
        (None, int | None, True),
        (1, int | None, True),
        ("1", int | None, False),
        ("1", int | str, True),
        # Literal: by value and exact type
        ("a", Literal["a", "b"], True),
        ("c", Literal["a", "b"], False),
        (1, Literal[1], True),
        (True, Literal[1], False),
        (1, Literal[True], False),
        # NewType by its supertype
        (3, SeriesId, True),
        ("3", SeriesId, False),
        # a type alias statement by its value
        ((("a", "b"),), Pairs, True),
        ((("a", 1),), Pairs, False),
        ([("a", "b")], Pairs, False),
        # tuples: variadic, and fixed by length and position
        ((), tuple[int, ...], True),
        ((1, 2), tuple[int, ...], True),
        ((1, "2"), tuple[int, ...], False),
        ([1, 2], tuple[int, ...], False),
        ((1, "a"), tuple[int, str], True),
        (("a", 1), tuple[int, str], False),
        ((1,), tuple[int, str], False),
        ((1, "a", "b"), tuple[int, str], False),
        # list, set, frozenset, dict with their elements
        ([1, 2], list[int], True),
        ([1, "2"], list[int], False),
        ((1, 2), list[int], False),
        ({1}, set[int], True),
        ({"1"}, set[int], False),
        (frozenset({1}), frozenset[int], True),
        (frozenset({"1"}), frozenset[int], False),
        ({1}, frozenset[int], False),
        ({"a": 1}, dict[str, int], True),
        ({1: 1}, dict[str, int], False),
        ({"a": "1"}, dict[str, int], False),
        ([[1], [2]], list[list[int]], True),
        ([[1], ["2"]], list[list[int]], False),
        # bare containers: any elements
        ([1, "2"], list, True),
        ((1, "2"), tuple, True),
        # other generics by origin only
        ([1, 2], Sequence[int], True),
        (["1"], Sequence[int], True),
        ({1}, Sequence[int], False),
        ({"a": 1}, Mapping[str, int], True),
        ([("a", 1)], Mapping[str, int], False),
        (len, Callable[[int], str], True),
        (1, Callable[[int], str], False),
        (int, type[str], True),
        (1, type[int], False),
        # not checked: Any, type variables, protocols
        (object(), Any, True),
        (object(), T, True),
        (object(), Sized, True),
    ],
)
def test_matches(value: object, annotation: object, expected: bool) -> None:  # noqa: FBT001
    assert matches(value, annotation) is expected


@pytest.mark.parametrize("annotation", [Never, LiteralString])
def test_an_annotation_the_hook_cannot_check_is_refused_by_name(annotation: object) -> None:
    with pytest.raises(TypeError, match=f"cannot check a drawn argument against {annotation!r}"):
        matches("a", annotation)
