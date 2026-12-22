"""A module's `__all__` is whole: every public name its users import is listed.

`__all__` says what a module offers its users. A name that another module
imports from it while `__all__` leaves it out reads as private by omission
and is still used: `from m import *` drops it, and a reader of `__all__`
does not see the module's real surface. So for each module of `gregoreo/`
that defines `__all__`, every public name a module of `gregoreo/`, `tests/`
or `bench/` takes with `from <module> import <name>` is in that `__all__`.

Not judged: a private name (`private_uses` in tests/test_code_style.py
refuses those), a submodule taken from its package (`from gregoreo.facts.domain
import checks`), a module with no `__all__`, and a name reached as an
attribute (`import m` then `m.x`), which no import names.
"""

import ast

from tests.test_code_style import package


def unlisted(sources: dict[str, str]) -> list[str]:
    """Each name taken from a module of `sources` that defines `__all__`
    without listing it. Sorted, one line each: `module.name (importer)`."""

    def module(path: str) -> str:
        return path.removesuffix(".py").removesuffix("/__init__").replace("/", ".")

    modules = {module(path) for path in sources}
    listed: dict[str, set[str]] = {}
    for path, source in sources.items():
        for node in ast.parse(source, path).body:
            if isinstance(node, ast.Assign) and any(
                isinstance(target, ast.Name) and target.id == "__all__" for target in node.targets
            ):
                listed[module(path)] = set(ast.literal_eval(node.value))
    return sorted(
        {
            f"{node.module}.{alias.name} ({path})"
            for path, source in sources.items()
            for node in ast.walk(ast.parse(source, path))
            if isinstance(node, ast.ImportFrom) and node.level == 0 and node.module in listed
            for alias in node.names
            if not alias.name.startswith("_")
            and alias.name not in listed[node.module]
            and f"{node.module}.{alias.name}" not in modules
        }
    )


# --- the package ------------------------------------------------------------------


def test_every_name_taken_from_a_module_is_in_its_all() -> None:
    sources = {**package(), **package("tests"), **package("bench")}
    found = unlisted(sources)
    assert found == [], f"{len(found)} taken but not in __all__:\n" + "\n".join(found)


# --- what it finds and what it leaves ---------------------------------------------


def test_a_name_taken_but_not_listed_is_found_once_per_importer() -> None:
    sources = {
        "gregoreo/m.py": '__all__ = ["a"]\na = 1\nb = 2\n',
        "gregoreo/u.py": "from gregoreo.m import a, b\n\n\ndef g():\n    from gregoreo.m import b\n",
        "tests/t.py": "def f():\n    from gregoreo.m import b\n    return b\n",
    }
    assert unlisted(sources) == ["gregoreo.m.b (gregoreo/u.py)", "gregoreo.m.b (tests/t.py)"]


def test_a_package_is_judged_by_the_all_of_its_init() -> None:
    sources = {
        "gregoreo/p/__init__.py": '__all__ = ("a",)\nfrom gregoreo.p.q import a, c\n',
        "gregoreo/p/q.py": "a = 1\nc = 3\n",
        "bench/b.py": "from gregoreo.p import c\n",
    }
    assert unlisted(sources) == ["gregoreo.p.c (bench/b.py)"]


def test_what_is_not_an_omission_passes() -> None:
    sources = {
        "gregoreo/p/__init__.py": '__all__ = ["a"]\na = 1\n_b = 2\n',
        "gregoreo/p/q.py": "c = 3\n",
        "gregoreo/n.py": "d = 4\n",
        "tests/t.py": (
            "from gregoreo.p import a\n"  # listed
            "from gregoreo.p import _b\n"  # private: another test's
            "from gregoreo.p import q\n"  # a submodule
            "from gregoreo.n import d\n"  # a module with no __all__
            "import gregoreo.p\n"  # an attribute, not an import of a name
        ),
    }
    assert unlisted(sources) == []
