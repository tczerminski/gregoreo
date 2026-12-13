"""A check is a pure function: its code imports nothing that reads the world.

The check contract (docs/adr/0044, "Decision 8: the check contract"): a
check is `(state, event) -> (new state, decisions)` in memory, with no
I/O, no clock, no randomness and no threads. Its whole input is in the
log, so a replay decides exactly what the live run decided. This test
holds the code to it by what it may import.

Why an allowlist and why an AST scan. Options were:

- A denylist (`time`, `random`, `os`, ...): always incomplete. `uuid`
  reads the clock and randomness, `secrets` reads randomness, `logging`
  reads the clock for its records; a module nobody thought of passes.
- Review only: the contract would hold until the first busy review.
- An allowlist (chosen): a new import fails until someone adds it here,
  next to the reason it is pure. The cost is one line per new module.
- import-linter (a contracts tool) instead of an AST scan: it states the
  same rule in config, but it is a dependency, and gregoreo's tests use
  only the standard library plus pytest and hypothesis. `ast` reads every
  `import` and `from` statement, including ones inside functions or under
  `if TYPE_CHECKING:`, which a scan of `sys.modules` after importing would
  miss.

The scan follows the gregoreo modules a check module imports, so a pure
check can't reach the clock through a helper in gregoreo.domain. It also
refuses the dynamic ways to import: calling `__import__`, and any use of
`importlib`, which would hide a module from an import statement.
"""

import ast
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
CHECKS = ROOT / "gregoreo" / "domain" / "checks"
CONTRACT = "docs/adr/0044-the-check-language-and-the-config-compiler.md (the check contract)"

# Standard-library modules a check may import, each pure: no I/O, no
# clock, no randomness, no threads.
ALLOWED = frozenset(
    {
        "abc",
        "bisect",  # gregoreo.domain.series: binary search in a list
        "collections.abc",
        "dataclasses",
        "enum",
        "hashlib",  # a check's version: a hash of its definition
        "json",  # the definition's canonical text, for that hash
        "math",
        "struct",  # the state codec
        "typing",
    }
)
# gregoreo's own modules a check may import: the domain, which is held to
# the same rule by following its imports (below).
ALLOWED_PREFIX = "gregoreo.domain"
# Names that import a module at run time without an import statement.
DYNAMIC = frozenset({"__import__", "importlib"})


def _module_name(path: Path) -> str:
    parts = path.relative_to(ROOT).with_suffix("").parts
    return ".".join(parts[:-1] if parts[-1] == "__init__" else parts)


def _absolute(module: str | None, level: int, importer: str, is_package: bool) -> str:
    """The absolute name of `from <dots><module> import ...` in `importer`."""
    if level == 0:
        assert module is not None
        return module
    package = importer.split(".")
    if not is_package:
        package = package[:-1]  # a module's own package
    base = package[: len(package) - (level - 1)]
    return ".".join([*base, module] if module else base)


def imports(source: str, importer: str, is_package: bool = False) -> list[str]:
    """Every module `source` imports, absolute, in order; dynamic imports as their name."""
    found = []
    for node in ast.walk(ast.parse(source)):
        match node:
            case ast.Import(names=names):
                found += [alias.name for alias in names]
            case ast.ImportFrom(module=module, level=level):
                found.append(_absolute(module, level, importer, is_package))
            case ast.Name(id=name) | ast.Attribute(attr=name) if name in DYNAMIC:
                found.append(name)
    return found


def refusals(source: str, importer: str, is_package: bool = False) -> list[str]:
    """Why `source` breaks the check contract, one line per import; empty if it doesn't."""
    wrong = []
    for name in imports(source, importer, is_package):
        if name in DYNAMIC or name.split(".")[0] == "importlib":
            wrong.append(f"{importer}: dynamic import {name!r} hides what a check reads")
        elif name not in ALLOWED and not (
            name == ALLOWED_PREFIX or name.startswith(ALLOWED_PREFIX + ".")
        ):
            wrong.append(f"{importer}: imports {name!r}, not on the allowlist")
    return wrong


def _path_of(module: str) -> Path | None:
    base = ROOT.joinpath(*module.split("."))
    for path in (base.with_suffix(".py"), base / "__init__.py"):
        if path.exists():
            return path
    return None


def _scanned() -> dict[str, Path]:
    """Every module under checks/, and every gregoreo module they reach."""
    todo = sorted(CHECKS.glob("*.py"))
    seen: dict[str, Path] = {}
    while todo:
        path = todo.pop()
        name = _module_name(path)
        if name in seen:
            continue
        seen[name] = path
        source = path.read_text(encoding="utf-8")
        for target in imports(source, name, path.name == "__init__.py"):
            if target.startswith("gregoreo.") and (found := _path_of(target)) is not None:
                todo.append(found)
    return seen


def test_every_check_module_imports_only_pure_modules():
    scanned = _scanned()
    assert {_module_name(p) for p in CHECKS.glob("*.py")} <= set(scanned)
    wrong = [
        line
        for name, path in sorted(scanned.items())
        for line in refusals(path.read_text(encoding="utf-8"), name, path.name == "__init__.py")
    ]
    assert not wrong, "\n".join(wrong) + f"\nsee {CONTRACT}"


def test_the_scan_follows_the_domain_modules_a_check_imports():
    # threshold.py -> gregoreo.domain.series -> bisect: a helper is held too.
    assert "gregoreo.domain.series" in _scanned()


# --- the scanner on its own ---------------------------------------------------


@pytest.mark.parametrize(
    "source",
    [
        "import time",
        "import os.path",
        "from datetime import datetime",
        "from random import random",
        "import uuid",
        "import secrets",
        "import threading",
        "from gregoreo.application import store",  # gregoreo, but not the domain
        "def f():\n    import time\n",  # inside a function
        "from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    import socket\n",
    ],
)
def test_an_impure_import_is_refused_naming_module_and_import(source):
    [line] = refusals(source, "gregoreo.domain.checks.fake")
    assert line.startswith("gregoreo.domain.checks.fake: imports ")


@pytest.mark.parametrize(
    "source",
    [
        "time = __import__('time')",
        "import importlib",
        "from importlib import import_module",
        "import importlib.util",
        "m = builtins.__import__('time')",
    ],
)
def test_a_dynamic_import_is_refused(source):
    lines = refusals(source, "gregoreo.domain.checks.fake")
    assert lines and all("dynamic import" in line for line in lines)


@pytest.mark.parametrize(
    "source",
    [
        "import math",
        "from collections.abc import Mapping",
        "from gregoreo.domain.series import Sample",
        "from gregoreo.domain import Labels",
        "from .debounce import Samples",  # gregoreo.domain.checks.debounce
        "from ..series import Sample",  # gregoreo.domain.series
    ],
)
def test_a_pure_import_is_accepted(source):
    assert refusals(source, "gregoreo.domain.checks.fake") == []


def test_a_relative_import_resolves_against_its_package():
    assert imports("from .base import Check", "gregoreo.domain.checks.threshold") == [
        "gregoreo.domain.checks.base"
    ]
    # In a package's __init__, one dot is the package itself.
    assert imports("from .base import Check", "gregoreo.domain.checks", is_package=True) == [
        "gregoreo.domain.checks.base"
    ]
    assert imports("from .. import series", "gregoreo.domain.checks.threshold") == [
        "gregoreo.domain"
    ]
    # Too many dots for the package climbs out of gregoreo: refused, not crashed.
    assert refusals("from .... import x", "gregoreo.domain.checks.fake") != []


def test_the_failure_names_the_contract(tmp_path, monkeypatch):
    # A check module that reads the clock fails the real test, with the ADR named.
    fake = tmp_path / "gregoreo" / "domain" / "checks"
    fake.mkdir(parents=True)
    (fake / "clocked.py").write_text("import time\n", encoding="utf-8")
    this = sys.modules[__name__]
    monkeypatch.setattr(this, "ROOT", tmp_path)
    monkeypatch.setattr(this, "CHECKS", fake)
    with pytest.raises(AssertionError) as caught:
        test_every_check_module_imports_only_pure_modules()
    message = str(caught.value)
    assert "gregoreo.domain.checks.clocked: imports 'time'" in message
    assert "docs/adr/0044" in message
