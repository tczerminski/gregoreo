"""Drawn arguments match their annotations (tests/drawn_types.py).

Each scenario builds a `@given` test, hands it to `check_drawn_types` as
tests/conftest.py does with every collected test, and runs it; or builds a
state machine with the module's `rule` and `initialize`. The inner tests keep
no example database: their failures are the expected outcome, not inputs to
replay. The wiring in tests/conftest.py is pinned by lying canaries, here and
in tests/test_drawn_types_canaries.py.
"""

import ast
from collections import Counter, OrderedDict, defaultdict, deque
from collections.abc import Callable, Collection, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, Literal, LiteralString, Never, Optional, TypeVar

import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st
from hypothesis.stateful import Bundle, RuleBasedStateMachine, run_state_machine_as_test

from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.domain.series import SeriesId
from tests.drawn_types import DrawnTypeMismatch, check_drawn_types, initialize, matches, rule

if TYPE_CHECKING:
    # Imported for the type checker only: at run time the name is missing, as
    # in a module that imports a type under TYPE_CHECKING to break a cycle.
    from decimal import Decimal

T = TypeVar("T")

type Pairs = tuple[tuple[str, str], ...]


class Outer:
    class Inner:
        pass


class PairList[K, V](list[tuple[K, V]]):
    """A generic of two arguments whose values are lists."""


class TwinList[T](list[tuple[T, T]]):
    """A generic of one argument whose elements are not that argument."""


class Index[T, U](dict[str, T]):
    """A generic of two arguments whose keys and values are not those arguments."""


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


def test_every_drawn_parameter_is_checked_not_only_the_first() -> None:
    @checked
    @quiet
    @given(m=st.integers(), k=st.integers(), n=st.text())
    def draws(m: int, k: int, n: int) -> None:
        pass

    with pytest.raises(DrawnTypeMismatch, match="drawn n="):
        draws()


def test_a_string_annotation_is_resolved_before_the_check() -> None:
    @checked
    @quiet
    @given(n=st.text())
    def draws(n: "int") -> None:  # noqa: UP037 - the spelling under test
        pass

    with pytest.raises(DrawnTypeMismatch, match="drawn n="):
        draws()


def test_annotated_is_checked_by_the_type_it_annotates() -> None:
    @checked
    @quiet
    @given(n=st.text())
    def draws(n: Annotated[int, "a count"]) -> None:
        pass

    with pytest.raises(DrawnTypeMismatch, match="annotated <class 'int'>"):
        draws()


def test_an_annotation_that_cannot_be_resolved_fails_its_own_test_not_the_collection() -> None:
    @quiet
    @given(n=st.integers())
    def draws(n: Decimal) -> None:
        pass

    check_drawn_types(draws)  # as at collection: nothing raised yet
    with pytest.raises(NameError, match="Decimal"):
        draws()


def test_a_large_value_is_shortened_in_the_message() -> None:
    @checked
    @quiet
    @given(n=st.just(list(range(1000))))
    def draws(n: int) -> None:
        pass

    with pytest.raises(DrawnTypeMismatch) as raised:
        draws()
    assert "..." in str(raised.value)
    assert len(str(raised.value)) < 200


def test_a_nested_class_is_named_with_its_outer_class() -> None:
    @checked
    @quiet
    @given(n=st.just(Outer.Inner()))
    def draws(n: int) -> None:
        pass

    with pytest.raises(DrawnTypeMismatch, match=r"is Outer\.Inner,"):
        draws()


def test_a_mismatch_is_a_type_error() -> None:
    assert issubclass(DrawnTypeMismatch, TypeError)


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


# --- State machines: the module's rule and initialize ------------------------


class Lying(RuleBasedStateMachine):
    @rule(n=st.text())
    def step(self, n: int) -> None:
        pass


class LyingAtStart(RuleBasedStateMachine):
    @initialize(n=st.text())
    def start(self, n: int) -> None:
        pass

    @rule()
    def step(self) -> None:
        pass


class SetUpFirst(RuleBasedStateMachine):
    """`initialize` runs before every rule: a plain rule would not."""

    def __init__(self) -> None:
        super().__init__()
        self.ready = False

    @initialize(n=st.integers())
    def start(self, n: int) -> None:
        self.ready = isinstance(n, int)

    @rule()
    def step(self) -> None:
        assert self.ready


class Honest(RuleBasedStateMachine):
    """A value a rule returns reaches its bundle, and the rule that draws it
    from the bundle is checked too: a lost return value would be None."""

    numbers = Bundle("numbers")

    @initialize(target=numbers, n=st.integers())
    def first(self, n: int) -> int:
        return n

    @rule(target=numbers, n=numbers)
    def again(self, n: int) -> int:
        return n + 1

    @rule(n=numbers)
    def use(self, n: int) -> None:
        pass


def test_a_rule_that_draws_the_wrong_type_fails() -> None:
    with pytest.raises(DrawnTypeMismatch, match=r"Lying\.step: drawn n="):
        run_state_machine_as_test(Lying, settings=quiet)


def test_an_initialize_rule_that_draws_the_wrong_type_fails() -> None:
    with pytest.raises(DrawnTypeMismatch, match=r"LyingAtStart\.start: drawn n="):
        run_state_machine_as_test(LyingAtStart, settings=quiet)


def test_a_checked_initialize_runs_before_every_rule() -> None:
    run_state_machine_as_test(SetUpFirst, settings=quiet)


def test_rules_that_draw_what_they_declare_pass_and_keep_their_results() -> None:
    run_state_machine_as_test(Honest, settings=quiet)


def test_a_rule_called_directly_is_checked_by_position_and_by_keyword() -> None:
    machine = Honest()
    assert machine.again(1) == 2
    assert machine.again(n=2) == 3
    with pytest.raises(DrawnTypeMismatch, match="drawn n='1'"):
        machine.again("1")
    with pytest.raises(DrawnTypeMismatch, match="drawn n='1'"):
        machine.again(n="1")


# --- Every state machine draws through the checked decorators ---------------

TESTS = Path(__file__).resolve().parent
UNCHECKED = {"rule", "initialize"}


def unchecked_decorators(source: str) -> list[str]:
    """Each use of Hypothesis' own `rule` or `initialize` in `source`, by line:
    imported by name (aliased or not), or reached through the module
    (`hypothesis.stateful.rule`, `hs.rule` after `import hypothesis.stateful
    as hs`, `stateful.rule` after `from hypothesis import stateful`), at any
    depth. Not seen: a module bound by assignment (`m = hs`), `getattr`,
    `importlib`; `from hypothesis.stateful import *` is ruff's to refuse."""
    tree = ast.parse(source)
    modules: set[str] = set()  # the names the module hypothesis.stateful is bound to
    found: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module == "hypothesis.stateful":
            found += [
                f"{node.lineno}: {alias.name}" for alias in node.names if alias.name in UNCHECKED
            ]
        elif isinstance(node, ast.ImportFrom) and node.module == "hypothesis":
            modules |= {
                alias.asname or alias.name for alias in node.names if alias.name == "stateful"
            }
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name.partition(".")[0] != "hypothesis":
                    continue
                # Without `as`, `import hypothesis.<x>` binds `hypothesis`,
                # and hypothesis.stateful is loaded wherever tests/drawn_types.py is.
                if alias.asname is None:
                    modules.add("hypothesis.stateful")
                elif alias.name == "hypothesis.stateful":
                    modules.add(alias.asname)
                elif alias.name == "hypothesis":
                    modules.add(f"{alias.asname}.stateful")
    found += [
        f"{node.lineno}: {ast.unparse(node)}"
        for node in ast.walk(tree)
        if isinstance(node, ast.Attribute)
        and node.attr in UNCHECKED
        and ast.unparse(node.value) in modules
    ]
    return found


@pytest.mark.parametrize(
    "source",
    [
        "from hypothesis.stateful import rule\n",
        "from hypothesis.stateful import RuleBasedStateMachine, initialize\n",
        "from hypothesis.stateful import rule as step\n",
        "import hypothesis.stateful as hs\n@hs.rule()\ndef f(): pass\n",
        "import hypothesis.stateful\nx = hypothesis.stateful.initialize\n",
        "import hypothesis\nx = hypothesis.stateful.rule\n",
        "import hypothesis as h\nx = h.stateful.rule\n",
        # any `import hypothesis.<x>` binds `hypothesis`, and hypothesis.stateful
        # is loaded once tests/drawn_types.py is
        "import hypothesis.strategies\n@hypothesis.stateful.rule()\ndef f(): pass\n",
        "def f():\n    from hypothesis.stateful import rule\n",
        "from hypothesis import stateful\nx = stateful.rule\n",
        "from hypothesis import stateful as machines\nx = machines.initialize\n",
    ],
)
def test_an_unchecked_decorator_is_found_in_every_import_form(source: str) -> None:
    assert unchecked_decorators(source)


@pytest.mark.parametrize(
    "source",
    [
        "from tests.drawn_types import initialize, rule\n",
        "from hypothesis.stateful import RuleBasedStateMachine, invariant, precondition\n",
        "import hypothesis.stateful as hs\nx = hs.invariant\n",
        "from other import stateful\nx = stateful.rule\n",
    ],
)
def test_the_checked_decorators_and_hypothesis_other_names_are_not(source: str) -> None:
    assert unchecked_decorators(source) == []


def unchecked_in(root: Path) -> list[str]:
    """`unchecked_decorators` over every `*.py` under `root`, subdirectories
    too, but `root/drawn_types.py`, which wraps Hypothesis' own: `path:line: use`."""
    return [
        f"{path.relative_to(root).as_posix()}:{line}"
        for path in sorted(root.rglob("*.py"))
        if path != root / "drawn_types.py"
        for line in unchecked_decorators(path.read_text(encoding="utf-8"))
    ]


def test_the_scan_reads_every_python_file_under_its_root(tmp_path: Path) -> None:
    (tmp_path / "containers").mkdir()
    (tmp_path / "containers" / "test_nested.py").write_text(
        "from hypothesis.stateful import rule\n"
    )
    # Only the root's drawn_types.py is exempt, not one of that name below it.
    (tmp_path / "containers" / "drawn_types.py").write_text(
        "from hypothesis.stateful import rule\n"
    )
    (tmp_path / "helpers.py").write_text("\nfrom hypothesis.stateful import initialize\n")
    (tmp_path / "drawn_types.py").write_text("from hypothesis.stateful import rule\n")
    (tmp_path / "test_clean.py").write_text("from tests.drawn_types import rule\n")
    assert unchecked_in(tmp_path) == [
        "containers/drawn_types.py:1: rule",
        "containers/test_nested.py:1: rule",
        "helpers.py:2: initialize",
    ]


def test_no_test_file_draws_through_hypothesis_own_rule_or_initialize() -> None:
    # A machine that imports Hypothesis' own decorators has its rules'
    # drawn arguments unchecked, silently; tests/drawn_types.py wraps them.
    assert unchecked_in(TESTS) == []


# --- The suite: tests/conftest.py checks every collected @given test ---------


@pytest.mark.xfail(
    raises=DrawnTypeMismatch, strict=True, reason="a lying strategy: the hook fails it"
)
@quiet
@given(n=st.text())
def test_a_lying_canary_fails(n: int) -> None:
    pass


# --- matches: each form of annotation ----------------------------------------


@pytest.mark.parametrize(
    ("value", "annotation", "expected"),
    [
        # classes, and PEP 484's int for float
        (1, int, True),
        ("1", int, False),
        (True, int, True),
        (1, float, True),
        (1.5, float, True),
        ("1.5", float, False),
        (1.5, int, False),
        (Labels.of({"a": "b"}), Labels, True),
        ((("a", "b"),), Labels, False),
        # None: as its class from typing.get_type_hints and a union, as
        # itself inside a builtin generic (list[None] keeps it)
        (None, type(None), True),
        (0, type(None), False),
        (None, None, True),
        (0, None, False),
        ([None], list[None], True),
        ([1], list[None], False),
        ({"a": None}, dict[str, None], True),
        ((1, None), tuple[int, None], True),
        ((1, 2), tuple[int, None], False),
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
        ({"a": 1, "b": "2"}, dict[str, int], False),
        ({"a": 1, 2: 3}, dict[str, int], False),
        ([[1], [2]], list[list[int]], True),
        ([[1], ["2"]], list[list[int]], False),
        # bare containers: any elements
        ([1, "2"], list, True),
        ((1, "2"), tuple, True),
        ({1: "2"}, dict, True),
        # an abstract origin: the elements by the value's kind, when it is a
        # list, tuple, set, frozenset or dict
        ([1, 2], Sequence[int], True),
        (["1"], Sequence[int], False),
        ((1, 2), Sequence[int], True),
        (("1",), Sequence[int], False),
        ((1, 2, 3), Sequence[int], True),
        ({1}, Sequence[int], False),
        ({1}, Collection[int], True),
        ({"a"}, Collection[int], False),
        (frozenset({"a"}), Collection[int], False),
        ({"a": 1}, Collection[str], True),
        ({1: "a"}, Collection[str], False),
        ({"a": 1}, Mapping[str, int], True),
        ({"a": "x"}, Mapping[str, int], False),
        ({1: 1}, Mapping[str, int], False),
        ([("a", 1)], Mapping[str, int], False),
        # any other value under a generic: by its origin only
        ("ab", Sequence[int], True),
        # a generic class of the suite's own: by its origin only, whatever
        # its arguments say of its contents
        (PairList([("a", 1)]), PairList[str, int], True),
        ([("a", 1)], PairList[str, int], False),
        (TwinList([(1, 2)]), TwinList[int], True),
        # the annotation's origin decides, not the value's class
        (PairList([(1, "a")]), list[tuple[str, int]], False),
        # collections' generic classes hold their arguments as elements
        (OrderedDict({"a": 1}), OrderedDict[str, int], True),
        (OrderedDict({"a": "x"}), OrderedDict[str, int], False),
        (deque([1, 2]), deque[int], True),
        (deque([1, "2"]), deque[int], False),
        (defaultdict(int, {"a": 1}), defaultdict[str, int], True),
        (defaultdict(str, {"a": "x"}), defaultdict[str, int], False),
        # a one-argument generic over a dict: what iterating it yields, the keys
        (Counter({"a": 1}), Counter[str], True),
        (Counter({1: 1}), Counter[str], False),
        (Index({"a": 1}), Index[int, str], True),
        (len, Callable[[int], str], True),
        (1, Callable[[int], str], False),
        (int, type[str], True),
        (1, type[int], False),
        # not checked
        (object(), Any, True),
    ],
)
def test_matches(value: object, annotation: object, expected: bool) -> None:  # noqa: FBT001
    assert matches(value, annotation) is expected


@pytest.mark.parametrize("annotation", [Never, LiteralString, T])
def test_an_annotation_the_hook_cannot_check_is_refused_by_name(annotation: object) -> None:
    with pytest.raises(TypeError, match=f"cannot check a drawn argument against {annotation!r}"):
        matches("a", annotation)
