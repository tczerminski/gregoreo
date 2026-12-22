"""The wiring of the drawn-type check (tests/conftest.py, tests/drawn_types.py),
pinned by lying canaries in a file of their own: a module-level test, a
method and a parametrized test, each strict xfail, so a canary the conftest
stops wrapping passes and fails the run. Each holds when it is selected
alone, by its node id."""

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from tests.drawn_types import DrawnTypeMismatch

quiet = settings(database=None, max_examples=5)
lying = pytest.mark.xfail(
    raises=DrawnTypeMismatch, strict=True, reason="a lying strategy: the hook fails it"
)


@lying
@quiet
@given(n=st.text())
def test_a_lying_canary_in_another_file_fails(n: int) -> None:
    pass


class TestCanary:
    @lying
    @quiet
    @given(n=st.text())
    def test_a_lying_method_fails(self, n: int) -> None:
        pass

    @pytest.mark.parametrize("case", [1, 2])
    @quiet
    @given(n=st.integers())
    def test_a_parametrized_method_is_wrapped_once(self, case: int, n: int) -> None:
        # Each item has its own bound method; the function is one.
        handle = getattr(TestCanary.test_a_parametrized_method_is_wrapped_once, "hypothesis", None)
        assert handle is not None
        assert not hasattr(handle.inner_test.__wrapped__, "__wrapped__")
        assert case in {1, 2}
        assert isinstance(n, int)


@lying
@pytest.mark.parametrize("case", [1, 2])
@quiet
@given(n=st.text())
def test_a_lying_parametrized_test_fails(case: int, n: int) -> None:
    pass


@pytest.mark.parametrize("case", [1, 2])
@quiet
@given(n=st.integers())
def test_a_test_with_several_items_is_wrapped_once(case: int, n: int) -> None:
    # A wrap adds a link to the `__wrapped__` chain (functools.wraps), and
    # the test function itself has none: one wrap, whatever the item count.
    handle = getattr(test_a_test_with_several_items_is_wrapped_once, "hypothesis", None)
    assert handle is not None
    assert not hasattr(handle.inner_test.__wrapped__, "__wrapped__")
    assert case in {1, 2}
    assert isinstance(n, int)
