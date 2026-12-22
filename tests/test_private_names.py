"""What the check of private names (tests/test_code_style.py, `private_uses`)
refuses and what it lets pass: each form of an import and of a name given as a
string, alone in a module of its own. Then the census of private methods a
test class overrides (`private_overrides`): what it lists and what it leaves
out."""

import pytest

from tests.test_code_style import private_overrides, private_uses


@pytest.mark.parametrize(
    ("line", "name"),
    [
        ("from m import _x", "m._x"),
        ("from m import _x as x", "m._x"),
        ("from m import a, _x", "m._x"),
        ("from m import __x", "m.__x"),
        ("from m import _X", "m._X"),
        ("from m import _x__", "m._x__"),
        ("from m._p import y", "m._p.y"),
        ("import m._p", "m._p"),
        ("import a, m._p as p", "m._p"),
        ("import _p", "_p"),
        ("from . import _x", "_x"),
        ("from .m import _x", "m._x"),
        ("from ..m import _x", "m._x"),
        ('setattr(m, "_x", 1)', "_x"),
        ('setattr(self, "_x", 1)', "_x"),
        ('setattr(self, f"_{x}", 1)', "_*"),
        ('delattr(m, "_x")', "_x"),
        ('getattr(m, "_x")', "_x"),
        ('getattr(m, "_x", None)', "_x"),
        ('hasattr(m, "_x")', "_x"),
        ('object.__setattr__(other, "_x", 1)', "_x"),
        ('monkeypatch.setattr(m, "_x", 1)', "_x"),
        ('monkeypatch.setattr(self, "_x", 1)', "_x"),
        ('monkeypatch.setattr(m, "_x", 1, raising=False)', "_x"),
        ('monkeypatch.setattr("a.m._x", 1)', "a.m._x"),
        ('monkeypatch.setattr("a._m.x", 1)', "a._m.x"),
        ('monkeypatch.setattr(target=m, name="_x", value=1)', "_x"),
        ('monkeypatch.setattr(f"{a}._x", 1)', "*._x"),
        ('monkeypatch.setattr(f"a.m._{x}", 1)', "a.m._*"),
        ('monkeypatch.delattr(m, "_x")', "_x"),
        ('monkeypatch.delattr("a.m._x")', "a.m._x"),
        ('monkeypatch.delattr(target="a.m._x")', "a.m._x"),
        ('patch("a.m._x")', "a.m._x"),
        ('patch(target="a.m._x")', "a.m._x"),
        ('mock.patch("a.m._x", 1)', "a.m._x"),
        ('unittest.mock.patch("a.m._x", 1)', "a.m._x"),
        ('patch.object(m, "_x")', "_x"),
        ('patch.object(m, attribute="_x")', "_x"),
        ('mock.patch.object(m, "_x", 1)', "_x"),
        ('patch.object(target="a._m", attribute="x")', "a._m"),
        ("patch.multiple(m, _x=1)", "_x"),
        ('patch.multiple(target="a._m", x=1)', "a._m"),
        ('mock.patch.multiple("a._m", x=1)', "a._m"),
        ('patch.dict("a.m._x", {})', "a.m._x"),
        ('patch.dict(in_dict="a.m._x")', "a.m._x"),
        ('vars(m)["_x"] = 1', "_x"),
        ('del vars(m)["_x"]', "_x"),
        ('vars(a.b)["_x"] = 1', "_x"),
        ('m.__dict__["_x"] = 1', "_x"),
    ],
)
def test_a_private_name_of_another_module_is_found(line: str, name: str) -> None:
    assert private_uses({"b.py": f"{line}\n"}) == [f"b.py:1 {name}"]


@pytest.mark.parametrize(
    "line",
    [
        "from m import x",
        "from m import x as _x",
        "import m as _m",
        "from . import x",
        "from __future__ import annotations",
        "from m import __version__",
        "import bench.__main__ as cli",
        "from m.__main__ import main",
        "from m import x_",
        "from m_p import x_y",
        "_x = 1",
        "def _f(): return _x",
        'setattr(m, "x", 1)',
        'setattr(m, "x", "_x")',
        'setattr(m, name, "_x")',
        'getattr(m, "x", "_x")',
        "getattr(m, name, None)",
        'getattr(m, "__doc__", None)',
        'hasattr(m, "x")',
        'hasattr(m, "__call__")',
        'delattr(m, "x")',
        'delattr(m, "__doc__")',
        'monkeypatch.setattr(m, "x", "_x")',
        'monkeypatch.setattr("a.m.x", "_x")',
        'monkeypatch.setattr("a.__main__.x", 1)',
        'monkeypatch.setattr(m, "__call__", 1)',
        'monkeypatch.setattr(f"a.m.{x}", 1)',
        'monkeypatch.setattr(f"a.m.{x}_y", 1)',
        'monkeypatch.setattr(m, "x", _x)',
        'monkeypatch.setenv("_X", "1")',
        'monkeypatch.setitem(d, "_x", 1)',
        'patch("a.m.x", "_x")',
        'patch("a.m.x", name="_mock")',
        'patch("a.m.x", attribute="_x")',
        'patch.object(m, "x", _x=1)',
        'patch.object(m, "x", name="_mock")',
        "patch.multiple(m, x=1)",
        'patch.multiple(m, name="_mock")',
        'patch.dict(d, {"_x": 1})',
        'patch.dict(d, name="_x")',
        'patch.dict(d, target="a._m")',
        'object.__setattr__(self, "_x", 1)',
        'object.__setattr__(other, "x", 1)',
        'super().__setattr__("_x", 1)',
        'record("_x")',
        'other.object(m, "_x")',
        'other.dict("m._x")',
        'vars(m)["x"] = 1',
        'vars(m)["__doc__"]',
        'd["_x"] = 1',
        '"from m import _x"',
    ],
)
def test_what_is_no_private_name_of_another_module_passes(line: str) -> None:
    assert private_uses({"b.py": f"{line}\n"}) == []


def test_an_import_is_found_wherever_it_stands() -> None:
    source = (
        "from typing import TYPE_CHECKING\n"
        "if TYPE_CHECKING:\n    from m import _a\n"
        "def f():\n    from m import _b\n"
        "class C:\n    def g(self):\n        with p('m._c'):\n            import m._d\n"
        "try:\n    from m import _e\nexcept ImportError:\n    pass\n"
    )
    assert private_uses({"b.py": source}) == [
        "b.py:11 m._e",
        "b.py:3 m._a",
        "b.py:5 m._b",
        "b.py:9 m._d",
    ]


def test_each_name_of_each_module_is_listed_in_order() -> None:
    sources = {"b.py": "from m import _y, _x\n", "a.py": "from m import _x\nimport m._p, n._q\n"}
    assert private_uses(sources) == [
        "a.py:1 m._x",
        "a.py:2 m._p",
        "a.py:2 n._q",
        "b.py:1 m._x",
        "b.py:1 m._y",
    ]


# --- the census of private overrides ----------------------------------------------

_PACKAGE = {
    "gregoreo/log.py": (
        "class Root:\n    def _x(self):\n        return 0\n\n\n"
        "class TenantLog(Root):\n"
        "    def _replay(self):\n        return 1\n\n"
        "    def _x(self):\n        return 2\n\n"
        "    def read(self):\n        return self._replay()\n"
    ),
}


def test_a_second_override_of_a_listed_method_is_a_row_of_its_own() -> None:
    hooks = {
        "tests/a.py": "class A(TenantLog):\n    def _replay(self):\n        return 3\n",
        "tests/b.py": "class B(TenantLog):\n    def _replay(self):\n        return 4\n",
        "tests/c.py": "class A(TenantLog):\n    def _replay(self):\n        return 5\n",
    }
    assert private_overrides(_PACKAGE, hooks) == [
        "tests/a.py A._replay (TenantLog)",
        "tests/b.py B._replay (TenantLog)",
        "tests/c.py A._replay (TenantLog)",
    ]


def test_an_override_through_a_helper_class_of_another_module_is_listed() -> None:
    hooks = {
        "tests/stores.py": "class KeepingLog(TenantLog):\n    def keep(self):\n        return 1\n",
        "tests/test_v.py": (
            "from tests.stores import KeepingLog\n\n\n"
            "def f():\n"
            "    class Interleaved(KeepingLog):\n"
            "        def _replay(self):\n            return 2\n"
            "    return Interleaved\n"
        ),
    }
    assert private_overrides(_PACKAGE, hooks) == ["tests/test_v.py Interleaved._replay (TenantLog)"]


def test_the_nearest_class_that_defines_the_method_is_named() -> None:
    hooks = {"tests/a.py": "class A(TenantLog):\n    def _x(self):\n        return 3\n"}
    assert private_overrides(_PACKAGE, hooks) == ["tests/a.py A._x (TenantLog)"]
    through_root = {"tests/a.py": "class A(Root):\n    def _x(self):\n        return 3\n"}
    assert private_overrides(_PACKAGE, through_root) == ["tests/a.py A._x (Root)"]


@pytest.mark.parametrize(
    "source",
    [
        # a public method, a dunder: not private
        "class A(TenantLog):\n    def read(self):\n        return 3\n",
        "class A(TenantLog):\n    def __init__(self):\n        pass\n",
        # a private method of the test class's own, no class of the package defines it
        "class A(TenantLog):\n    def _mine(self):\n        return 3\n",
        # the same name on a class that does not inherit from the package's
        "class A(object):\n    def _replay(self):\n        return 3\n",
        "class A:\n    def _replay(self):\n        return 3\n",
    ],
)
def test_what_is_no_override_of_a_private_method_is_not_listed(source: str) -> None:
    assert private_overrides(_PACKAGE, {"tests/a.py": source}) == []
