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

What is enforced, exactly:

- Every module under gregoreo/facts/domain/checks/, recursively, is scanned.
- The scan follows every gregoreo module those reach: the X of `import X`
  and `from X import Y`, and X.Y when Y is itself a module (`from
  gregoreo.facts.domain import series`, `from .. import series`). So a check
  can't reach the clock through a helper in gregoreo.facts.domain.
- It scans the `__init__.py` of every ancestor package of a scanned
  module, up to and including gregoreo/facts/domain/, since Python runs them on
  import. Not gregoreo/__init__.py: the package root, above the domain;
  see `_ANCESTORS_FROM`.
- Every import must be on the allowlist below or under gregoreo.facts.domain.
- The names that load or run code without an import statement, or read
  a file, are refused wherever they appear as a name or an attribute:
  `__import__`, `importlib`, `__builtins__`, `builtins`, `eval`, `exec`,
  `compile` and `open`.

Not enforced: what a module does with what it may import (a pure module
can still keep a global, or start nothing but loop forever). The import
list is the part of the contract a test can hold cheaply.
"""

import ast
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
CHECKS = ROOT / "gregoreo" / "facts" / "domain" / "checks"
CONTRACT = "docs/adr/0044-the-check-language-and-the-config-compiler.md (the check contract)"

# Standard-library modules a check may import, each pure: no I/O, no
# clock, no randomness, no threads.
ALLOWED = frozenset(
    {
        "abc",
        "bisect",  # gregoreo.facts.domain.series: binary search in a list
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
ALLOWED_PREFIX = "gregoreo.facts.domain"
# Names that load or run code without an import statement, or reach the
# builtins that do, or read a file. Refused as a name or an attribute
# (`builtins.open`, `x.__import__`), so an alias can't hide them.
ESCAPES = frozenset(
    {"__import__", "importlib", "__builtins__", "builtins", "eval", "exec", "compile", "open"}
)
# The highest package whose __init__.py the scan runs. Python runs every
# ancestor's __init__ on import, so gregoreo/__init__.py runs too; but it
# is the package root above the domain (a docstring, importing nothing
# from gregoreo, docs/adr/0065), and nothing a check calls goes through
# it. Stopping at gregoreo.facts.domain keeps every domain __init__ held.
_ANCESTORS_FROM = "gregoreo.facts.domain"


def _module_name(path: Path) -> str:
    parts = path.relative_to(ROOT).with_suffix("").parts
    return ".".join(parts[:-1] if parts[-1] == "__init__" else parts)


def _absolute(module: str | None, level: int, importer: str, *, is_package: bool) -> str:
    """The absolute name of `from <dots><module> import ...` in `importer`."""
    if level == 0:
        assert module is not None
        return module
    package = importer.split(".")
    if not is_package:
        package = package[:-1]  # a module's own package
    base = package[: len(package) - (level - 1)]
    return ".".join([*base, module] if module else base)


def imports(source: str, importer: str, *, is_package: bool = False) -> list[str]:
    """Every module `source` imports, absolute, in order; escapes as their name."""
    found = []
    for node in ast.walk(ast.parse(source)):
        match node:
            case ast.Import(names=names):
                found += [alias.name for alias in names]
            case ast.ImportFrom(module=module, level=level):
                found.append(_absolute(module, level, importer, is_package=is_package))
            case ast.Name(id=name) | ast.Attribute(attr=name) if name in ESCAPES:
                found.append(name)
    return found


def followed(source: str, importer: str, *, is_package: bool = False) -> list[str]:
    """The modules `source` may load: what `imports` names, and X.Y for `from X import Y`.

    X.Y is only a candidate: Y may be a name defined in X, not a module;
    the scan follows it only if a file for it exists.
    """
    found = []
    for node in ast.walk(ast.parse(source)):
        match node:
            case ast.Import(names=names):
                found += [alias.name for alias in names]
            case ast.ImportFrom(module=module, level=level, names=names):
                base = _absolute(module, level, importer, is_package=is_package)
                found += [base, *(f"{base}.{alias.name}" for alias in names)]
            case _:
                pass  # imports alone are followed
    return found


def refusals(source: str, importer: str, *, is_package: bool = False) -> list[str]:
    """Why `source` breaks the check contract, one line per import; empty if it doesn't."""
    wrong = []
    for name in imports(source, importer, is_package=is_package):
        if name in ESCAPES or name.split(".")[0] in ESCAPES:
            wrong.append(f"{importer}: {name!r} loads or runs code past the allowlist")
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


def _ancestors(name: str) -> list[str]:
    """The packages whose __init__ Python runs to import `name`, from _ANCESTORS_FROM down."""
    parts = name.split(".")
    packages = [".".join(parts[:i]) for i in range(1, len(parts))]
    return [p for p in packages if p == _ANCESTORS_FROM or p.startswith(_ANCESTORS_FROM + ".")]


def _scanned() -> dict[str, Path]:
    """Every module under checks/ (recursively), every gregoreo module they
    reach, and the __init__ of every ancestor package of those."""
    todo = sorted(CHECKS.rglob("*.py"))
    seen: dict[str, Path] = {}
    while todo:
        path = todo.pop()
        name = _module_name(path)
        if name in seen:
            continue
        seen[name] = path
        source = path.read_text(encoding="utf-8")
        targets = followed(source, name, is_package=path.name == "__init__.py") + _ancestors(name)
        for target in targets:
            if target.startswith("gregoreo.") and (found := _path_of(target)) is not None:
                todo.append(found)
    return seen


def test_every_check_module_imports_only_pure_modules() -> None:
    scanned = _scanned()
    modules = {_module_name(p) for p in CHECKS.rglob("*.py")}
    assert modules
    assert modules <= set(scanned)
    wrong = [
        line
        for name, path in sorted(scanned.items())
        for line in refusals(
            path.read_text(encoding="utf-8"), name, is_package=path.name == "__init__.py"
        )
    ]
    assert not wrong, "\n".join(wrong) + f"\nsee {CONTRACT}"


def test_the_scan_follows_the_domain_modules_a_check_imports() -> None:
    # check.py -> gregoreo.facts.domain.series -> bisect: a helper is held too.
    assert "gregoreo.facts.domain.series" in _scanned()


def test_the_validator_of_a_definition_is_held_to_the_contract_too() -> None:
    # A replay runs it on what the log holds: it may ask nothing of the world either.
    assert "gregoreo.facts.domain.checks.definition" in _scanned()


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
        "from gregoreo.ingest.application import store",  # gregoreo, but not the domain
        "def f():\n    import time\n",  # inside a function
        "from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    import socket\n",
    ],
)
def test_an_impure_import_is_refused_naming_module_and_import(source: str) -> None:
    [line] = refusals(source, "gregoreo.facts.domain.checks.fake")
    assert line.startswith("gregoreo.facts.domain.checks.fake: imports ")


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
def test_a_dynamic_import_is_refused(source: str) -> None:
    lines = refusals(source, "gregoreo.facts.domain.checks.fake")
    assert lines
    assert all("past the allowlist" in line for line in lines)


@pytest.mark.parametrize(
    "source",
    [
        "f = __builtins__['open']",
        "import builtins",
        "x = builtins.open",
        "eval('1')",
        "exec('import time')",
        "code = compile('x', 'f', 'exec')",
        "with open('/etc/hosts') as f: pass",
    ],
    ids=[
        "__builtins__",
        "import builtins",
        "builtins attribute",
        "eval",
        "exec",
        "compile",
        "open",
    ],
)
def test_a_builtin_escape_is_refused(source: str) -> None:
    lines = refusals(source, "gregoreo.facts.domain.checks.fake")
    assert lines
    assert all("past the allowlist" in line for line in lines)


@pytest.mark.parametrize(
    "source",
    [
        "import math",
        "from collections.abc import Mapping",
        "from gregoreo.facts.domain.series import Sample",
        "from gregoreo.facts.domain import Labels",
        "from .debounce import Samples",  # gregoreo.facts.domain.checks.debounce
        "from ..series import Sample",  # gregoreo.facts.domain.series
    ],
)
def test_a_pure_import_is_accepted(source: str) -> None:
    assert refusals(source, "gregoreo.facts.domain.checks.fake") == []


def test_a_relative_import_resolves_against_its_package() -> None:
    assert imports(
        "from .base import DecidingProjection", "gregoreo.facts.domain.checks.check"
    ) == ["gregoreo.facts.domain.checks.base"]
    # In a package's __init__, one dot is the package itself.
    assert imports(
        "from .base import DecidingProjection", "gregoreo.facts.domain.checks", is_package=True
    ) == ["gregoreo.facts.domain.checks.base"]
    # The module named, and the name imported from it as a candidate module.
    assert followed("from .. import series", "gregoreo.facts.domain.checks.check") == [
        "gregoreo.facts.domain",
        "gregoreo.facts.domain.series",
    ]
    # Too many dots for the package climbs out of gregoreo: refused, not crashed.
    assert refusals("from ..... import x", "gregoreo.facts.domain.checks.fake") != []


def _fake_tree(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, files: dict[str, str]) -> None:
    """A gregoreo tree in tmp_path holding `files` ({relative path: source}), scanned instead."""
    for relative, source in files.items():
        path = tmp_path / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(source, encoding="utf-8")
    this = sys.modules[__name__]
    monkeypatch.setattr(this, "ROOT", tmp_path)
    monkeypatch.setattr(this, "CHECKS", tmp_path / "gregoreo" / "facts" / "domain" / "checks")


def _failure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, files: dict[str, str]) -> str:
    _fake_tree(tmp_path, monkeypatch, files)
    with pytest.raises(AssertionError) as caught:
        test_every_check_module_imports_only_pure_modules()
    return str(caught.value)


@pytest.mark.parametrize(
    "line", ["from gregoreo.facts.domain import clocky", "from .. import clocky"]
)
def test_a_submodule_imported_by_name_from_its_package_is_followed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, line: str
) -> None:
    message = _failure(
        tmp_path,
        monkeypatch,
        {
            "gregoreo/facts/domain/checks/fine.py": line + "\n",
            "gregoreo/facts/domain/clocky.py": "import time\n",
        },
    )
    assert "gregoreo.facts.domain.clocky: imports 'time'" in message


def test_an_impure_package_init_fails(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # Python runs gregoreo/facts/domain/__init__.py to import any check module.
    message = _failure(
        tmp_path,
        monkeypatch,
        {
            "gregoreo/facts/domain/__init__.py": "import socket\n",
            "gregoreo/facts/domain/checks/fine.py": "import math\n",
        },
    )
    assert "gregoreo.facts.domain: imports 'socket'" in message


def test_a_check_module_in_a_subpackage_is_scanned(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    message = _failure(
        tmp_path,
        monkeypatch,
        {"gregoreo/facts/domain/checks/deep/er/clocked.py": "import time\n"},
    )
    assert "gregoreo.facts.domain.checks.deep.er.clocked: imports 'time'" in message


def test_the_facade_above_the_domain_is_not_scanned(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # gregoreo/__init__.py is above the domain; see _ANCESTORS_FROM.
    _fake_tree(
        tmp_path,
        monkeypatch,
        {"gregoreo/__init__.py": "import time\n", "gregoreo/facts/domain/checks/fine.py": ""},
    )
    test_every_check_module_imports_only_pure_modules()


def test_the_failure_names_the_contract(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # A check module that reads the clock fails the real test, with the ADR named.
    fake = tmp_path / "gregoreo" / "facts" / "domain" / "checks"
    fake.mkdir(parents=True)
    (fake / "clocked.py").write_text("import time\n", encoding="utf-8")
    this = sys.modules[__name__]
    monkeypatch.setattr(this, "ROOT", tmp_path)
    monkeypatch.setattr(this, "CHECKS", fake)
    with pytest.raises(AssertionError) as caught:
        test_every_check_module_imports_only_pure_modules()
    message = str(caught.value)
    assert "gregoreo.facts.domain.checks.clocked: imports 'time'" in message
    assert "docs/adr/0044" in message
