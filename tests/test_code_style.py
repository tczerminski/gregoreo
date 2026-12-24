"""Code style: a private helper used by one function is a closure inside it.

AGENTS.md ("Code style") and ADR 0066: "a function used by one function only
is a closure inside it, not a module-level helper". Held by reviewers alone,
the rule leaks: each helper looks harmless on its own. So this module is the
checker, an AST scan of every `*.py` under `gregoreo/`. Tests and bench are
not scanned and their references do not count, with one exception: the
classes of `tests/` are read for the methods they override (see "Exempt").

- A **candidate** is a `def` or `async def` whose name has one leading
  underscore and is not a dunder (`_x`, not `__x__`), defined directly in a
  module body or directly in a class body.
- A **reference** is a name or an attribute that mypy resolves to the
  candidate (`mypy --export-ref-info`: each expression's fully qualified
  target), anywhere in `gregoreo/`: `a._h` for a module function, `a.C._h`
  for a method, or the same method reached through a subclass of C
  (`a.D._h`, C and D named in full). An import is no reference, its uses are. An
  annotation holds none: mypy resolves no function there. An attribute
  mypy cannot resolve (an `Any` or untyped receiver) reaches nothing, and
  is listed as unresolved, which the package's test refuses: no
  conservative fallback, the type gate types every receiver. A reference
  inside the candidate itself (recursion) is not a caller.
- **Used by one function:** every reference lies in the body of one and the
  same function F, in the candidate's own module (a function nested in F
  counts as inside F), and none lies at module or class level, in a
  decorator or a default value. The fix: fold the candidate
  into F as a closure.
- **Used by nothing:** a candidate with no reference is dead code. The fix:
  remove it.
- **Exempt by rule, never by name:** a decorated candidate (any decorator);
  an override: a method another class of its tree defines too (a base or
  a subclass, through any depth, each class named in full as mypy resolves
  its bases: two unrelated classes of one simple name, two inner `State`s,
  two `Handler`s of two functions, are two trees; a base mypy exports no
  reference for, a bare name of a class of an enclosing function, is read
  from the source, the nearest such class, under a block of that function
  too; one named before its class in the same function is refused, an
  UnboundLocalError at run time), never a same-named
  method of an unrelated class, and
  never a module function; a method a class in `tests/`
  overrides, directly or through other test classes, its bases matched by
  simple name (a seam a test hooks into, not a single-use helper); a
  candidate referenced from more than one function, from module or class
  level, or from another module.
- A test class that defines a private method names its bases as classes
  the scan resolves (a class of `gregoreo/` or `tests/`, an imported name,
  a builtin): a base held in a variable would hide an override.
- A `def` under a module-level `if` or `try` is not a candidate: chosen at
  import time, not a module body's.
- A class is told apart by its module's path and its place in it, never by
  `id()`: a scanned tree may be freed and a later class reuse its id.
- Not followed, each loud or held by the type gate, none in `gregoreo/`: a
  parameter or a local variable that shadows an enclosing function's class
  and is then a base (the override is exempt silently, but mypy refuses
  such a base: "Variable ... is not valid as a type"); a subclass in an
  inner function whose bare base names both a module class and a class the
  enclosing function defines after the inner function (mypy's module class
  is followed, where Python takes the function's: one helper is flagged).

Why an AST scan over mypy's references and not a linter: no linter knows
"one caller"; names alone can't tell `self._run` from another module's
`_run`, mypy's resolved targets can. mypy runs once per set of sources
(the package's once per import of this module), on a copy in a temporary directory.

Also here: a private name stays in its module (`private_uses`), over
`gregoreo/`, `bench/` and `tests/`; and the census of the private methods of
`gregoreo/` that a class of `tests/` or `bench/` overrides
(`private_overrides`), an exact list.
"""

import ast
import atexit
import builtins
import contextlib
import functools
import gc
import json
import re
import shutil
import sys
import tempfile
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import mypy.api
import pytest

ROOT = Path(__file__).resolve().parent.parent


@dataclass(frozen=True)
class _Candidate:
    path: str
    node: ast.FunctionDef | ast.AsyncFunctionDef
    qualname: str
    # The functions the candidate's module or class body lies inside (a
    # class defined in a function): empty for a module's or a top class's.
    inside: tuple[ast.AST, ...]
    # Its class, named in full as mypy names it (`m.A.State`, `m.Handler@26`
    # for one in a function); None for a module function.
    owner: str | None


@dataclass(frozen=True)
class _Reference:
    path: str
    # The functions whose bodies hold the reference, outermost first.
    inside: tuple[ast.AST, ...]
    # In a decorator, a default value or an annotation: evaluated where the
    # function is defined, so never inside one caller.
    loose: bool
    # What mypy resolved the name or attribute to, fully qualified.
    targets: frozenset[str]


def _is_candidate(name: str) -> bool:
    return name.startswith("_") and not name.startswith("__")


def _module(path: str) -> str:
    """`gregoreo/x/y.py` -> `gregoreo.x.y`; a package's `__init__.py` -> the package."""
    return path.removesuffix(".py").removesuffix("/__init__").replace("/", ".")


def _mypy(work: Path, cache: Path, paths: Iterable[str]) -> str:
    """Check `paths` of `work`, exporting each module's references into
    `cache`; what mypy printed.

    Through `mypy.api`, in this process. The tests here start mypy again
    and again, each time on another few lines, and as a process of its own
    each took 0.50 s: half of it Python and mypy starting, most of the rest mypy
    reading typeshed's builtins. In this process, with the builtins already
    in `cache` (`_builtins`), it takes 0.03 s. The other option was one
    mypy run over the modules of many tests: as fast, but a test would no
    longer say what it checks beside its answer, and a drawn example cannot
    be in a run made before it is drawn.

    The cost: mypy raises the garbage collector's thresholds and the
    recursion limit for its whole process, which is this one, so both are
    put back. And mypy's memory stays with this process, where a child gave
    it back at its end: about four times the memory (525 MiB at its peak for
    the two files of the guard's tests, 133 MiB with children), in each
    pytest-xdist worker that runs one of them.
    """
    thresholds, limit = gc.get_threshold(), sys.getrecursionlimit()
    try:
        with contextlib.chdir(work):
            printed, errors, _ = mypy.api.run(
                [
                    *("--config-file=", "--export-ref-info", "--no-sqlite-cache"),
                    *("--cache-dir", str(cache)),
                    *("--explicit-package-bases", "--check-untyped-defs"),
                    *paths,
                ]
            )
    finally:
        gc.set_threshold(*thresholds)
        sys.setrecursionlimit(limit)
    return printed + errors


@functools.cache
def _builtins() -> Path:
    """A mypy cache that holds what checking an empty module reads: typeshed's
    builtins and what they import. Made once per import of this module (pytest
    and `tests.test_code_style` import it apart), and copied for each run: no
    run sees another's modules."""
    directory = tempfile.TemporaryDirectory()
    atexit.register(directory.cleanup)
    work = Path(directory.name)
    (work / "empty.py").touch()
    _mypy(work, work / "cache", ["empty.py"])
    # A source named like one of these modules is answered by its own
    # references or, when mypy cannot parse it, by none.
    for refs in (work / "cache").rglob("*.refs.json"):
        refs.unlink()
    return work / "cache"


@functools.cache
def _refs(sources: tuple[tuple[str, str], ...]) -> dict[str, list[dict[str, Any]]]:
    """Each module's references as mypy resolves them: (line, column,
    fully qualified target) entries from `--export-ref-info`. One mypy run
    per set of sources, cached: the package's is shared by the tests that
    read it. Type errors don't stop the export; a missing file of refs (a
    syntax error, a crash) fails here."""
    with tempfile.TemporaryDirectory() as directory:
        work = Path(directory)
        for path, source in sources:
            (work / path).parent.mkdir(parents=True, exist_ok=True)
            (work / path).write_text(source, encoding="utf-8")
        cache = work / ".mypy_cache"
        # Its files' times too: mypy takes an entry whose time changed as stale.
        shutil.copytree(_builtins(), cache, copy_function=shutil.copy2)
        printed = _mypy(work, cache, [path for path, _ in sources])
        version = f"{sys.version_info.major}.{sys.version_info.minor}"
        found = {}
        for path, _ in sources:
            file = cache / version / (path.removesuffix(".py") + ".refs.json")
            assert file.exists(), f"mypy exported no references for {path}:\n{printed}"
            found[path] = json.loads(file.read_text(encoding="utf-8"))
        return found


def _scan(
    path: str, tree: ast.Module, refs: list[dict[str, Any]], found: Mapping[str, Any]
) -> None:
    """Add one module's candidates, references, unresolved attributes,
    methods and function names to `found`."""
    functions = (ast.FunctionDef, ast.AsyncFunctionDef)
    # mypy's place of a name is where its expression starts: `self._a._b`,
    # `self._a` and `self` start alike, so a target is told apart by its
    # last part. One that matches no attribute there is the bare name's,
    # under the name it was imported as (`from a import _h as h`). An
    # attribute through such an alias (`m.h`) is not told apart: no such
    # re-export is in gregoreo/.
    names: dict[tuple[int, int], str] = {}
    attributes: dict[tuple[int, int], set[str]] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Name):
            names[node.lineno, node.col_offset] = node.id
        elif isinstance(node, ast.Attribute):
            attributes.setdefault((node.lineno, node.col_offset), set()).add(node.attr)
    at: dict[tuple[int, int, str], set[str]] = {}
    for ref in refs:
        target, place = ref["target"], (ref["line"], ref["column"])
        # A class under a function is `m.S@3`: its name, `S`, without the line.
        last = re.sub(r"@\d+$", "", target.rsplit(".", 1)[-1])
        if last not in attributes.get(place, ()) and place in names:
            last = names[place]
        at.setdefault((*place, last), set()).add(target)

    def local_base(named: ast.expr, node: ast.ClassDef, inside: tuple[ast.AST, ...]) -> set[str]:
        """The class a base of `node` names where mypy resolves none: a bare
        name of a class defined in an enclosing function (`def f(): class A:
        ...; class B(A): ...`), for which mypy exports no reference (it does
        for `A.State` there, and for any base outside a function). The
        nearest enclosing function holding a class of that name, as Python
        looks a name up: in its body or under an `if`, a `try`, a `with` or
        a loop of it, never inside a function or a class nested in it. An
        empty set if none, the base then unfollowed and an override through
        it flagged, loud. A class of the function `node` lies in, defined
        after `node`, is refused: the name is that function's local, unbound
        when `node` is made."""
        if not isinstance(named, ast.Name):
            return set()

        def classes(nodes: Iterable[ast.AST]) -> Iterator[ast.ClassDef]:
            """The classes among `nodes` and under them, never entering a
            class or a function."""
            for child in nodes:
                if isinstance(child, ast.ClassDef):
                    yield child
                elif not isinstance(child, functions):
                    yield from classes(ast.iter_child_nodes(child))

        for function in reversed(inside):
            for statement in classes(getattr(function, "body", [])):
                if statement.name != named.id:
                    continue
                if function is inside[-1] and statement.lineno > node.lineno:
                    raise ValueError(
                        f"{path}:{node.lineno} class {node.name}: its base {named.id} is the "
                        f"function's class of line {statement.lineno}, named before it is "
                        "defined (an UnboundLocalError at run time)"
                    )
                # Named as `visit` names a class under a function.
                return {f"{_module(path)}.{statement.name}@{statement.lineno}"}
        return set()

    def visit(
        node: ast.AST,
        prefix: str,
        inside: tuple[ast.AST, ...],
        *,
        loose: bool,
        defining: bool,
        owner: str | None,
    ) -> None:
        """`defining`: the node is a direct child of a module or class body;
        `owner`: the class whose body it is in, named in full, if any."""
        if isinstance(node, functions):
            found["names"][node] = prefix + node.name
            if defining and _is_candidate(node.name):
                candidate = _Candidate(path, node, prefix + node.name, inside, owner)
                found["candidates"].append(candidate)
            args = node.args
            arguments = (*args.posonlyargs, *args.args, *args.kwonlyargs, args.vararg, args.kwarg)
            outside: list[ast.AST] = [
                *node.decorator_list,
                *args.defaults,
                *(default for default in args.kw_defaults if default is not None),
                *(a.annotation for a in arguments if a is not None and a.annotation is not None),
                *([node.returns] if node.returns is not None else []),
            ]
            for child in outside:
                visit(child, prefix, inside, loose=True, defining=False, owner=None)
            for child in node.body:
                visit(
                    child,
                    prefix + node.name + ".",
                    (*inside, node),
                    loose=loose,
                    defining=False,
                    owner=None,
                )
            return
        if isinstance(node, ast.ClassDef):
            # Named as mypy names it, so a base mypy resolves is this name:
            # a class in a class is `m.A.State`; one anywhere under a function
            # is `m.Handler@26`, its line kept (an inner class of such a class
            # too: `m.State@27`, not through its owner), so two `Handler`s of
            # two functions of one module are two classes, not one tree.
            if inside:
                qualified = f"{_module(path)}.{node.name}@{node.lineno}"
            elif owner:
                qualified = f"{owner}.{node.name}"
            else:
                qualified = f"{_module(path)}.{node.name}"
            found["classes"][_class_key(path, node)] = qualified
            bases = found["bases"].setdefault(qualified, set())
            for written in node.bases:
                named = written.value if isinstance(written, ast.Subscript) else written
                if isinstance(named, ast.Name | ast.Attribute):
                    last = named.id if isinstance(named, ast.Name) else named.attr
                    place = (named.lineno, named.col_offset, last)
                    bases |= at.get(place) or local_base(named, node, inside)
            for child in node.body:
                if isinstance(child, functions):
                    found["methods"].setdefault(child.name, set()).add(_class_key(path, node))
            for child in (*node.decorator_list, *node.bases, *node.keywords):
                visit(child, prefix, inside, loose=loose, defining=False, owner=owner)
            for child in node.body:
                visit(
                    child,
                    prefix + node.name + ".",
                    inside,
                    loose=loose,
                    defining=True,
                    owner=qualified,
                )
            return
        if isinstance(node, ast.AnnAssign):
            visit(node.annotation, prefix, inside, loose=True, defining=False, owner=owner)
            for part in (node.target, node.value):
                if part is not None:
                    visit(part, prefix, inside, loose=loose, defining=False, owner=owner)
            return
        if isinstance(node, (ast.Name, ast.Attribute)):
            name = node.id if isinstance(node, ast.Name) else node.attr
            targets = frozenset(
                t
                for t in at.get((node.lineno, node.col_offset, name), ())
                if not t.startswith("*.")
            )
            if targets:
                found["references"].append(_Reference(path, inside, loose, targets))
            elif isinstance(node, ast.Attribute) and _is_candidate(name):
                found["unresolved"].append((path, node))
        for child in ast.iter_child_nodes(node):
            visit(child, prefix, inside, loose=loose, defining=False, owner=owner)

    for child in tree.body:
        visit(child, "", (), loose=False, defining=True, owner=None)


def _simple(qualified: str) -> str:
    """A class's simple name, as a test class's base is matched by: `m.A.State`
    -> `State`, `m.Handler@26` -> `Handler` (the line mypy adds to a class
    defined in a function)."""
    return re.sub(r"@\d+$", "", qualified.rsplit(".", 1)[-1])


def _class_key(path: str, node: ast.ClassDef) -> tuple[str, int, int]:
    """Which class a node is: its module's path and its place there."""
    return path, node.lineno, node.col_offset


def _base_name(base: ast.expr) -> str | None:
    """A base class as its simple name: `Log`, `snap.Reference` -> `Reference`."""
    if isinstance(base, ast.Subscript):  # Generic[T], Protocol[T]
        base = base.value
    if isinstance(base, ast.Attribute):
        return base.attr
    return base.id if isinstance(base, ast.Name) else None


def _overridden(hooks: dict[str, str]) -> set[tuple[str, str]]:
    """(class name, method name) for each method a class in `hooks` overrides:
    every class it inherits from, through the classes of `hooks` themselves
    (`KeepAll(Reference)`, `Reference(KeepingLog)`, `KeepingLog(LogWriter)`),
    by simple name."""
    classes: dict[str, list[tuple[list[str], list[str]]]] = {}
    for path, source in hooks.items():
        for node in ast.walk(ast.parse(source, path)):
            if isinstance(node, ast.ClassDef):
                bases = [b for b in map(_base_name, node.bases) if b is not None]
                methods = [
                    child.name
                    for child in node.body
                    if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef))
                ]
                classes.setdefault(node.name, []).append((bases, methods))
    pairs = set()
    for shapes in classes.values():
        for bases, methods in shapes:
            ancestors, todo = set(), list(bases)
            while todo:
                name = todo.pop()
                if name not in ancestors:
                    ancestors.add(name)
                    todo += [b for found, _ in classes.get(name, ()) for b in found]
            pairs |= {(ancestor, method) for ancestor in ancestors for method in methods}
    return pairs


def _resolves(base: ast.expr, classes: set[str], imported: set[str]) -> bool:
    """Whether a base names a known class, an imported name or a builtin."""
    if isinstance(base, ast.Subscript):  # Generic[T], Protocol[T]
        return _resolves(base.value, classes, imported)
    if isinstance(base, ast.Attribute):  # `snap.Reference`: through an imported module
        root: ast.expr = base
        while isinstance(root, ast.Attribute):
            root = root.value
        return base.attr in classes or (isinstance(root, ast.Name) and root.id in imported)
    if isinstance(base, ast.Name):
        return base.id in classes or base.id in imported or base.id in vars(builtins)
    return False  # a call, `type(...)`: nothing to name


def unresolved_bases(sources: dict[str, str], hooks: dict[str, str]) -> list[str]:
    """Each class in `hooks` (tests/) that defines a private method while a base
    of it is neither a class of `sources` or `hooks` nor a name its module
    imports (or a builtin): the guard finds a test class's overrides by its
    bases' simple names, so a base held in a parameter, an alias or a call
    would hide one.
    Sorted, one line each: `path:line Class (base: text)`."""
    classes = {
        node.name
        for source in (*sources.values(), *hooks.values())
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.ClassDef)
    }
    wrong = []
    for path, source in hooks.items():
        tree = ast.parse(source, path)
        imported = {
            (alias.asname or alias.name).split(".")[0]
            for node in ast.walk(tree)
            if isinstance(node, ast.Import | ast.ImportFrom)
            for alias in node.names
        }

        for node in ast.walk(tree):
            if not isinstance(node, ast.ClassDef) or not any(
                isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef)
                and _is_candidate(child.name)
                for child in node.body
            ):
                continue
            wrong += [
                f"{path}:{node.lineno} {node.name} (base: {ast.unparse(base)})"
                for base in node.bases
                if not _resolves(base, classes, imported)
            ]
    return sorted(wrong)


def private_overrides(sources: dict[str, str], hooks: dict[str, str]) -> list[str]:
    """Each private method a class in `hooks` (tests/, bench/) defines while a
    class of `sources` (gregoreo/) it inherits from defines it too: an override
    of a private method, which ties a test to a name and a signature as a
    patched private does, and which `SLF` accepts (the override and its
    `super()._x()` belong to the subclass). Inheritance is followed through the
    classes of both, by simple name, as the closure guard follows it
    (`Reference(KeepingLog)`, `KeepingLog(LogWriter)`); the nearest class of
    `sources` that defines the method is named. One row per override, a second
    override of an already listed method a row of its own. Sorted, one line
    each: `path Class._x (Base)`; no line number, so an edit above the class
    moves no row."""

    def classes(tree: dict[str, str]) -> Iterator[tuple[str, ast.ClassDef]]:
        for path, source in tree.items():
            for node in ast.walk(ast.parse(source, path)):
                if isinstance(node, ast.ClassDef):
                    yield path, node

    def methods(node: ast.ClassDef) -> set[str]:
        return {
            child.name
            for child in node.body
            if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef)
        }

    def bases(node: ast.ClassDef) -> list[str]:
        return [b for b in map(_base_name, node.bases) if b is not None]

    package: dict[str, list[ast.ClassDef]] = {}
    for _, node in classes(sources):
        package.setdefault(node.name, []).append(node)
    tested: dict[str, list[ast.ClassDef]] = {}
    for _, node in classes(hooks):
        tested.setdefault(node.name, []).append(node)

    def owner(node: ast.ClassDef, method: str) -> str | None:
        """The nearest class of `sources` above `node` that defines `method`."""
        seen: set[str] = set()
        todo = bases(node)
        while todo:
            name, todo = todo[0], todo[1:]
            if name in seen:
                continue
            seen.add(name)
            if any(method in methods(found) for found in package.get(name, ())):
                return name
            for found in (*package.get(name, ()), *tested.get(name, ())):
                todo += bases(found)
        return None

    return sorted(
        f"{path} {node.name}.{method} ({base})"
        for path, node in classes(hooks)
        for method in sorted(methods(node))
        if _is_candidate(method) and (base := owner(node, method)) is not None
    )


def _found(sources: dict[str, str]) -> dict[str, Any]:
    items = tuple(sorted(sources.items()))
    refs = _refs(items)
    found: dict[str, Any] = {
        "candidates": [],
        "references": [],
        "unresolved": [],
        "methods": {},
        "classes": {},
        "bases": {},
        "names": {},
    }
    for path, source in items:
        _scan(path, ast.parse(source, path), refs[path], found)
    return found


def violations(
    sources: dict[str, str], hooks: dict[str, str] | None = None
) -> tuple[list[str], list[str]]:
    """(used by one function, used by nothing) over `sources`, path to text, each
    sorted; `hooks`, path to text (tests/), are read only for the methods their
    classes override."""
    found = _found(sources)
    overridden = _overridden(hooks or {})
    by_target: dict[str, list[_Reference]] = {}
    for reference in found["references"]:
        for target in reference.targets:
            by_target.setdefault(target, []).append(reference)
    # mypy names an inherited method by the class it is reached through:
    # `self.m()` in a subclass is `...Subclass.m`, though its base class
    # defines it. So a method's references are those through its class or
    # any subclass, each named in full, its bases as mypy resolved them.
    bases_of: dict[str, set[str]] = found["bases"]
    subclasses: dict[str, set[str]] = {}
    for name, bases in bases_of.items():
        for base in bases:
            subclasses.setdefault(base, set()).add(name)

    def closure(owner: str, links: dict[str, set[str]]) -> set[str]:
        """`owner` and every class `links` lead to from it, through any depth."""
        seen, todo = set(), [owner]
        while todo:
            if (name := todo.pop()) not in seen:
                seen.add(name)
                todo += links.get(name, ())
        return seen

    def an_override(owner: str, method: str) -> bool:
        """Whether another class of `owner`'s tree (its bases and subclasses,
        named in full) defines `method` too: an override, or the method one
        overrides. Inheritance, never a name: an unrelated class's method of
        the same name overrides nothing, whatever the class is called."""
        related = closure(owner, subclasses) | closure(owner, bases_of)
        keys = found["methods"].get(method, ())
        return sum(found["classes"][key] in related for key in keys) > 1

    def reaching(candidate: _Candidate) -> list[_Reference]:
        if candidate.owner is None:
            return by_target.get(f"{_module(candidate.path)}.{candidate.node.name}", [])
        classes = closure(candidate.owner, subclasses)
        found_by = []
        for target, references in by_target.items():
            through, _, name = target.rpartition(".")
            if name == candidate.node.name and through in classes:
                found_by += references
        return found_by

    one, unused = [], []
    for candidate in found["candidates"]:
        node = candidate.node
        owner = candidate.owner
        if node.decorator_list or (owner is not None and an_override(owner, node.name)):
            continue
        # A method a test class overrides is a hook: its class by simple name.
        if owner is not None and (_simple(owner), node.name) in overridden:
            continue
        references = reaching(candidate)
        # Recursion: a reference inside the candidate itself is no caller.
        callers = [r for r in references if all(f is not node for f in r.inside)]
        where = f"{candidate.path}:{node.lineno} {candidate.qualname}"
        if not callers:
            unused.append(f"{where} (no caller)")
            continue
        # F: the outermost function holding the reference below the body
        # the candidate is defined in; none means module or class level.
        depth = len(candidate.inside)
        outers = {
            r.inside[depth]
            if r.path == candidate.path and not r.loose and len(r.inside) > depth
            # A reference that exempts: no function, so never one caller.
            else None
            for r in callers
        }
        if len(outers) == 1 and None not in outers:
            (outer,) = outers
            one.append(f"{where} (only caller: {found['names'][outer]})")
    return sorted(one), sorted(unused)


def unresolved(sources: dict[str, str]) -> list[str]:
    """Each attribute `x._name` mypy resolved to nothing (`x` typed `Any`, or
    not typed): no candidate is reached through it, so a caller there would
    be missed. Sorted, `path:line expression`."""
    found = _found(sources)
    # Only a name some candidate has: an annotation's `hashlib._Hash` names
    # no function of the scan, and mypy exports no reference for it.
    names = {candidate.node.name for candidate in found["candidates"]}
    return sorted(
        f"{path}:{node.lineno} {ast.unparse(node)}"
        for path, node in found["unresolved"]
        if node.attr in names
    )


def private_uses(sources: Mapping[str, str]) -> list[str]:
    """Each private name of another module that `sources`, path to text, take:
    imported, or reached by a string. A test that takes one holds an
    implementation, not an API; a name one module of gregoreo takes from
    another is not private. The fix: a public name, or the public behaviour
    behind it.

    A name is private if a part of its dotted path starts with an underscore
    and is no dunder (`_x`, `m._x`, `__x`; not `__main__`). Refused:

    - an import of one or through one, wherever it stands and whatever it is
      called there: `from m import _x as x`, `from . import _x`,
      `from m._p import y`, `import m._p`;
    - one given as a string, by a dotted path or as an attribute's name:
      `getattr`, `hasattr`, `setattr` and `delattr`, the builtins or pytest's
      `monkeypatch`; `patch`, `patch.object`, `patch.multiple` and
      `patch.dict` of `unittest.mock`; `object.__setattr__`, but for a frozen
      class setting its own field, whose first argument is `self`; a key
      written on `vars(x)` or `x.__dict__`.

    Refused as well, though no module's private name is taken: the scan does
    not know whose a name is. An underscore module of the standard library or
    of a dependency (`_typeshed`, `_thread`), a public function named so
    (`setattr(os, "_exit", f)`), an object's own field (`setattr(self,
    f"_{name}", v)`). None is in the tree; a list of exceptions waits for one.

    Not seen, among others (examples, not the whole list): a name put together
    at run time (of an f-string the written parts are read); a dunder called
    directly, but for `object.__setattr__` (`m.__setattr__("_x", 1)`,
    `object.__delattr__(other, "_x")`, `m.__getattribute__("_x")`);
    `operator.attrgetter("_x")`; the attributes' dict through a method or a
    variable (`vars(m).get("_x")`, `.pop`, `.update`, `m.__dict__.update(...)`,
    `d = vars(m)`); a patcher under another name (`patch as p`); an import by a
    string (`importlib.import_module("m._p")`, `pytest.importorskip`).
    Following them takes the values of variables, or a list of methods with no
    end. An attribute, `x._y`, is ruff's SLF001. Options for the imports were
    ruff's PLC2701 (preview only, and blind to an import inside one top-level
    package, so to every one between gregoreo's modules) or this scan, which
    reads the strings too.

    Sorted, one line each: `path:line name`."""

    def private(dotted: str) -> bool:
        return any(
            part.startswith("_") and not (part.startswith("__") and part.endswith("__"))
            for part in dotted.split(".")
        )

    def text(node: ast.expr) -> str:
        """A string as written, `*` for each value an f-string fills in; empty
        for any other expression."""
        if isinstance(node, ast.JoinedStr):
            return "".join(text(part) or "*" for part in node.values)
        return node.value if isinstance(node, ast.Constant) and isinstance(node.value, str) else ""

    def called(function: ast.expr) -> list[str]:
        """The last two names of what a call calls: `mock.patch.object` ->
        patch, object."""
        if isinstance(function, ast.Attribute):
            return [*called(function.value), function.attr][-2:]
        return [function.id] if isinstance(function, ast.Name) else []

    def taken(node: ast.AST) -> list[str]:
        """The names a node imports from another module or gives as strings."""
        match node:
            case ast.Import():
                return [alias.name for alias in node.names]
            case ast.ImportFrom():
                return [f"{node.module or ''}.{alias.name}" for alias in node.names]
            case ast.Subscript(value=ast.Call(func=ast.Name(id="vars"))):
                return [text(node.slice)]
            case ast.Subscript(value=ast.Attribute(attr="__dict__")):
                return [text(node.slice)]
            case ast.Call(
                func=ast.Attribute(attr="__setattr__"),
                args=[ast.Name(id="self"), *_],
            ):
                return []
            case ast.Call():
                keywords = {k.arg: text(k.value) for k in node.keywords if k.arg is not None}
                # The keywords that name the target; any other is a value, as
                # the `name` that `patch` gives its Mock.
                fields: list[str] = []
                match called(node.func):
                    case ["patch", "multiple"]:
                        fields = list(keywords)
                        named = ["target"]
                    case ["patch", "object"]:
                        named = ["target", "attribute"]
                    case ["patch", "dict"]:
                        named = ["in_dict"]
                    case [*_, "patch"]:
                        named = ["target"]
                    case [*_, "setattr" | "delattr"]:
                        named = ["target", "name"]
                    case [*_, "getattr" | "hasattr"] | ["object", "__setattr__"]:
                        named = []
                    case _:
                        return []
                # The target is one dotted path, or its owner and then its
                # name; what follows it is the new value, any string.
                target = [text(argument) for argument in node.args[:2]]
                target = target[:1] if target and target[0] else target
                target += [keywords.get(k, "") for k in named]
                return target + fields
            case _:
                return []

    return sorted(
        f"{path}:{node.lineno} {name.lstrip('.')}"
        for path, source in sources.items()
        for node in ast.walk(ast.parse(source, path))
        if isinstance(node, ast.stmt | ast.expr)
        for name in taken(node)
        if private(name)
    )


def package(directory: str = "gregoreo") -> dict[str, str]:
    found = sorted((ROOT / directory).rglob("*.py"))
    return {str(p.relative_to(ROOT)): p.read_text(encoding="utf-8") for p in found}


# --- the package -----------------------------------------------------------------


def test_a_private_helper_used_by_one_function_is_a_closure() -> None:
    one, _ = violations(package(), package("tests"))
    assert one == [], f"{len(one)} to fold into their only caller:\n" + "\n".join(one)


def test_no_private_helper_is_left_unused() -> None:
    _, unused = violations(package(), package("tests"))
    assert unused == [], f"{len(unused)} unused:\n" + "\n".join(unused)


def test_every_reference_to_a_private_function_name_resolves() -> None:
    # The guard counts only what mypy resolves: an attribute it cannot (its
    # receiver `Any` or untyped) would hide a caller. The type gate types
    # every receiver; none is left.
    found = unresolved(package())
    assert found == [], f"{len(found)} unresolved:\n" + "\n".join(found)


def test_no_module_takes_a_private_name_of_another() -> None:
    sources = {**package(), **package("bench"), **package("tests")}
    # A directory the scan skipped would pass by being unread.
    assert {"gregoreo/__main__.py", "bench/stack.py", "tests/stores.py"} <= set(sources)
    found = private_uses(sources)
    assert found == [], f"{len(found)} private names taken:\n" + "\n".join(found)


def test_every_test_class_with_a_private_method_names_its_bases() -> None:
    # Name the base as the class it is: `class Logged(Handler)`, not a base
    # held in a variable, so the guard sees what a test overrides.
    wrong = unresolved_bases(package(), package("tests"))
    assert wrong == [], "\n".join(wrong)


def test_the_private_methods_tests_override_are_listed() -> None:
    # The census of a blind spot ADR 0070 names: an override of a private
    # method of gregoreo's, which `SLF` accepts. Each row is a test tied to a
    # private name; the list only shrinks. A new row is a new tie: drive the
    # public API instead, or record why not before adding the row.
    found = private_overrides(package(), {**package("tests"), **package("bench")})
    assert found == [
        "tests/containers/conftest.py Logged._read_body (Handler)",
        "tests/containers/conftest.py Logged._reply (Handler)",
        "tests/test_chart_reads.py Deleting._ended (LogSeries)",
        "tests/test_chart_reads.py Removing._ended (LogSeries)",
        "tests/test_decisions_recorded.py BuggyOn66._decide (Check)",
        "tests/test_phases.py SkippingMachine._step (SeriesPhaseMachine)",
    ], "\n".join(found)


def test_the_scan_reaches_every_process() -> None:
    # A package the scan skipped would pass by being unread.
    paths = set(package())
    assert {
        "gregoreo/__main__.py",
        "gregoreo/facts/domain/checks/check.py",
        "gregoreo/ingest/domain/registry.py",
        "gregoreo/query/domain/shard_view.py",
        "gregoreo/deliver/application/deliverer.py",
        "gregoreo/verify/__init__.py",
    } <= paths


# --- the checker on its own, over synthetic sources ------------------------------


def _check(**modules: str) -> tuple[list[str], list[str]]:
    return violations({f"{name}.py": source for name, source in modules.items()})


def test_a_module_helper_with_one_caller_is_found() -> None:
    source = "def _h():\n    return 1\n\n\ndef f():\n    return _h()\n"
    assert _check(m=source) == (["m.py:1 _h (only caller: f)"], [])


def test_a_method_with_one_caller_is_found_by_attribute() -> None:
    source = (
        "class C:\n"
        "    def run(self):\n"
        "        return self._h()\n"
        "\n"
        "    def _h(self):\n"
        "        return 1\n"
    )
    assert _check(m=source) == (["m.py:5 C._h (only caller: C.run)"], [])


def test_an_async_helper_is_a_candidate() -> None:
    source = "async def _h():\n    return 1\n\n\nasync def f():\n    return await _h()\n"
    assert _check(m=source) == (["m.py:1 _h (only caller: f)"], [])


def test_a_helper_with_no_reference_is_unused() -> None:
    assert _check(m="def _h():\n    return 1\n") == ([], ["m.py:1 _h (no caller)"])


def test_recursion_alone_is_not_a_caller() -> None:
    source = "def _h(n):\n    return _h(n - 1) if n else 0\n"
    assert _check(m=source) == ([], ["m.py:1 _h (no caller)"])
    source += "\n\ndef f():\n    return _h(3)\n"
    assert _check(m=source) == (["m.py:1 _h (only caller: f)"], [])


def test_a_function_nested_in_the_caller_counts_as_the_caller() -> None:
    source = (
        "def _h():\n"
        "    return 1\n"
        "\n"
        "\n"
        "def f():\n"
        "    def g():\n"
        "        return _h()\n"
        "\n"
        "    return g() + _h()\n"
    )
    assert _check(m=source) == (["m.py:1 _h (only caller: f)"], [])


def test_sibling_closures_calling_each_other_inside_the_caller_count_as_the_caller() -> None:
    # A chain folded into its outermost caller: sibling closures at one level,
    # calling each other, are no candidates, and a helper only they reach is
    # used by that caller alone.
    source = (
        "def _h():\n"
        "    return 1\n"
        "\n"
        "\n"
        "def f():\n"
        "    def _a():\n"
        "        return _b() + _h()\n"
        "\n"
        "    def _b():\n"
        "        return _h()\n"
        "\n"
        "    return _a()\n"
    )
    assert _check(m=source) == (["m.py:1 _h (only caller: f)"], [])
    folded = source.split("\n\n\n", 1)[1].replace("_h()", "1")
    assert _check(m=folded) == ([], [])


def test_two_callers_exempt() -> None:
    source = (
        "def _h():\n    return 1\n\n\ndef f():\n    return _h()\n\n\ndef g():\n    return _h()\n"
    )
    assert _check(m=source) == ([], [])


def test_a_module_level_table_exempts() -> None:
    source = "def _h():\n    return 1\n\n\nTABLE = {'h': _h}\n\n\ndef f():\n    return _h()\n"
    assert _check(m=source) == ([], [])


def test_a_class_level_reference_exempts() -> None:
    source = (
        "def _h():\n"
        "    return 1\n"
        "\n"
        "\n"
        "class C:\n"
        "    hook = _h\n"
        "\n"
        "    def run(self):\n"
        "        return _h()\n"
    )
    assert _check(m=source) == ([], [])


def test_a_decorated_helper_is_exempt() -> None:
    source = (
        "class C:\n"
        "    @property\n"
        "    def _h(self):\n"
        "        return 1\n"
        "\n"
        "    def run(self):\n"
        "        return self._h\n"
        "\n"
        "    @staticmethod\n"
        "    def _unused():\n"
        "        return 2\n"
    )
    assert _check(m=source) == ([], [])


def test_a_reference_in_a_decorator_or_a_default_exempts() -> None:
    # Each beside a call in the same function `f`, so only the place exempts:
    # inside `f`'s body, on a function nested in it, and at module level.
    # An annotation holds no reference: mypy resolves none to a function
    # there (a function is no type, `Annotated`'s metadata included).
    head = "def _h():\n    return 1\n\n\n"
    for loose in (
        "def f():\n    @_h\n    def g():\n        pass\n\n    return _h()\n",
        "def f():\n    def g(x=_h):\n        pass\n\n    return _h()\n",
        "def f():\n    def g(x=_h, /):\n        pass\n\n    return _h()\n",
        "def f():\n    def g(*, x=_h):\n        pass\n\n    return _h()\n",
        "@_h\ndef f():\n    return _h()\n",
        "def f(x=_h):\n    return _h()\n",
    ):
        assert _check(m=head + loose) == ([], []), loose


def test_a_method_in_two_classes_is_an_override_and_exempt() -> None:
    source = (
        "class Base:\n"
        "    def run(self):\n"
        "        return self._decide()\n"
        "\n"
        "    def _decide(self):\n"
        "        return 0\n"
        "\n"
        "\n"
        "class Child(Base):\n"
        "    def _decide(self):\n"
        "        return 1\n"
    )
    assert _check(m=source) == ([], [])


def test_a_method_in_two_classes_of_two_modules_is_exempt() -> None:
    base = "class Base:\n    def run(self):\n        return self._decide()\n\n    def _decide(self):\n        return 0\n"
    child = "from a import Base\n\n\nclass Child(Base):\n    def _decide(self):\n        return 1\n"
    assert _check(a=base, b=child) == ([], [])


def test_a_same_named_helper_of_unrelated_classes_is_no_override() -> None:
    # The exemption follows inheritance, not names: two classes that share
    # no base each have a private helper of one name, each called once by
    # its own class. Neither overrides the other, so each is a helper used
    # by one function. (A ledger's `_opened` once escaped this way, through
    # an unrelated log's `_opened`.)
    source = (
        "class Ledger:\n"
        "    def run(self):\n"
        "        return self._opened()\n"
        "\n"
        "    def _opened(self):\n"
        "        return 0\n"
        "\n"
        "\n"
        "class Log:\n"
        "    def run(self):\n"
        "        return self._opened()\n"
        "\n"
        "    def _opened(self):\n"
        "        return 1\n"
    )
    assert _check(m=source) == (
        [
            "m.py:13 Log._opened (only caller: Log.run)",
            "m.py:5 Ledger._opened (only caller: Ledger.run)",
        ],
        [],
    )
    # In two modules alike, and a module function of the name is no method.
    ledger, log = source.split("\n\n\nclass Log")
    assert _check(a=ledger + "\n", b="class Log" + log) == (
        [
            "a.py:5 Ledger._opened (only caller: Ledger.run)",
            "b.py:5 Log._opened (only caller: Log.run)",
        ],
        [],
    )
    function = "def _opened():\n    return 0\n\n\ndef f():\n    return _opened()\n"
    assert _check(a=function, b=source) == (
        [
            "a.py:1 _opened (only caller: f)",
            "b.py:13 Log._opened (only caller: Log.run)",
            "b.py:5 Ledger._opened (only caller: Ledger.run)",
        ],
        [],
    )


def test_a_class_is_told_apart_by_its_place_not_its_object() -> None:
    # Classes were once told apart by id(): a scanned module's tree may be
    # freed before the next is parsed, a later class reuses the id, and two
    # classes count as one (an override reported as foldable, now and then).
    # The key is the place: equal for the same class parsed twice (two
    # objects), apart for the same text in two modules.
    source = "x = 1\n\n\nclass C:\n    pass\n"
    [first] = [n for n in ast.walk(ast.parse(source)) if isinstance(n, ast.ClassDef)]
    [again] = [n for n in ast.walk(ast.parse(source)) if isinstance(n, ast.ClassDef)]
    assert first is not again
    assert _class_key("a.py", first) == _class_key("a.py", again) == ("a.py", 4, 0)
    assert _class_key("a.py", first) != _class_key("b.py", again)
    # And through the checker: one class per module, at the same place in each.
    base = "class Base:\n    def run(self):\n        return self._decide()\n\n    def _decide(self):\n        return 0\n"
    child = "from a import Base\n\n\nclass Child(Base):\n    def run(self):\n        return 1\n\n    def _decide(self):\n        return 1\n"
    assert _check(a=base, b=child) == ([], [])


def test_a_method_a_test_class_overrides_is_a_hook() -> None:
    # A test subclass overriding a private method makes it a seam: it stays a
    # method. The test module's references still don't count.
    base = "class Log:\n    def recover(self):\n        return self._replay()\n\n    def _replay(self):\n        return 0\n"
    seam = "class Interleaved(Log):\n    def _replay(self):\n        return 1\n"
    assert violations({"log.py": base}) == (["log.py:5 Log._replay (only caller: Log.recover)"], [])
    assert violations({"log.py": base}, {"tests/t.py": seam}) == ([], [])
    # Nested in a test function, as tests define them, it counts too.
    nested = "def test_x():\n    class Interleaved(Log):\n        def _replay(self):\n            return 1\n"
    assert violations({"log.py": base}, {"tests/t.py": nested}) == ([], [])
    # Through another test class, its base named through a module.
    chain = (
        "class Reference(Log):\n    pass\n\n\n"
        "class KeepAll(snap.Reference):\n    def _replay(self):\n        return 1\n"
    )
    assert violations({"log.py": base}, {"tests/t.py": chain}) == ([], [])
    # A generic base, by its class.
    typed = "class Typed(Log[int]):\n    def _replay(self):\n        return 1\n"
    assert violations({"log.py": base}, {"tests/t.py": typed}) == ([], [])
    # A method of a class made inside a function, overridden by a test class
    # whose base is a parameter named as that class (the server's handler).
    made = (
        "def handler():\n"
        "    class Handler:\n"
        "        def do_POST(self):\n"
        "            return self._read_body()\n"
        "\n"
        "        def _read_body(self):\n"
        "            return b''\n"
        "\n"
        "    return Handler\n"
    )
    found = "m.py:6 handler.Handler._read_body (only caller: handler.Handler.do_POST)"
    named = "def _logging(Handler):\n    class Logged(Handler):\n        def _read_body(self):\n            return b'x'\n"
    assert violations({"m.py": made}, {"tests/t.py": named}) == ([], [])
    # A base that is any other variable is not followed: the override is unseen.
    unnamed = named.replace("Handler", "base")
    assert violations({"m.py": made}, {"tests/t.py": unnamed}) == ([found], [])
    # A test class of the same method name that inherits nothing of it: no hook.
    alike = "class Machine(RuleBasedStateMachine):\n    def _replay(self):\n        return 1\n"
    assert violations({"log.py": base}, {"tests/t.py": alike}) == (
        ["log.py:5 Log._replay (only caller: Log.recover)"],
        [],
    )
    # A module function is no method: a test method of its name changes nothing.
    helper = "def _h():\n    return 1\n\n\ndef f():\n    return _h()\n"
    same = "class Log:\n    def _h(self):\n        return 1\n"
    assert violations({"m.py": helper}, {"tests/t.py": same}) == (
        ["m.py:1 _h (only caller: f)"],
        [],
    )
    # A test's call of a helper is no caller, and a test function is no class.
    calls = "def _h():\n    return 1\n\n\ndef test_y(m):\n    return m._h(), _h()\n"
    assert violations({"m.py": "def _h():\n    return 1\n"}, {"tests/t.py": calls}) == (
        [],
        ["m.py:1 _h (no caller)"],
    )


def test_a_reference_from_another_module_exempts() -> None:
    helper = "def _h():\n    return 1\n\n\ndef f():\n    return _h()\n"
    for other in (
        "import a\n\n\ndef g():\n    return a._h()\n",
        "from a import _h\n\n\ndef g():\n    return _h()\n",
        "from a import _h as h\n\n\ndef g():\n    return h()\n",
    ):
        assert _check(a=helper, b=other) == ([], []), other
    # Called from one function of another module only: still not foldable.
    other = "import a\n\n\ndef g():\n    return a._h()\n"
    assert _check(a="def _h():\n    return 1\n", b=other) == ([], [])


@pytest.mark.parametrize("path", ["typing.py", "types.py", "empty.py", "a.py"])
def test_a_module_mypy_cannot_parse_is_refused_whatever_its_name(path: str) -> None:
    """The first three are named like modules of the cache each run starts from
    (`_builtins`), whose references must not answer for a source's."""
    with pytest.raises(AssertionError, match=f"exported no references for {path}"):
        violations({path: "def f(:\n"})


def test_a_same_named_attribute_mypy_cannot_resolve_is_no_reference() -> None:
    # No conservative fallback: an untyped receiver's `x._h` reaches nothing,
    # and is listed as unresolved, which the package's test refuses.
    helper = "def _h():\n    return 1\n\n\ndef f():\n    return _h()\n"
    other = "class C:\n    def g(self, x):\n        return x._h\n"
    sources = {"a.py": helper, "b.py": other}
    assert violations(sources) == (["a.py:1 _h (only caller: f)"], [])
    assert unresolved(sources) == ["b.py:3 x._h"]
    # Typed, it is resolved: to this one, or to another of the name.
    typed = "import a\n\n\ndef g(x: type[a.C]) -> object:\n    return x._h\n"
    method = "class C:\n    def _h(self):\n        return 1\n\n\n" + helper
    sources = {"a.py": method, "b.py": typed}
    assert violations(sources) == (["a.py:6 _h (only caller: f)"], [])
    assert unresolved(sources) == []


def test_an_import_alone_is_no_reference() -> None:
    # Its uses are: an import nobody calls through reaches nothing.
    helper = "def _h():\n    return 1\n\n\ndef f():\n    return _h()\n"
    assert _check(a=helper, b="from a import _h\n") == (["a.py:1 _h (only caller: f)"], [])


def test_dunders_and_public_names_are_not_candidates() -> None:
    source = (
        "def __getattr__(name):\n"
        "    return name\n"
        "\n"
        "\n"
        "def helper():\n"
        "    return 1\n"
        "\n"
        "\n"
        "class C:\n"
        "    def __init__(self):\n"
        "        self.x = 1\n"
    )
    assert _check(m=source) == ([], [])


def test_a_nested_function_is_not_a_candidate() -> None:
    # A closure already is what the rule asks for.
    source = "def f():\n    def _g():\n        return 1\n\n    return _g()\n"
    assert _check(m=source) == ([], [])


def test_a_method_of_a_nested_class_is_a_candidate() -> None:
    source = (
        "class Alert:\n"
        "    class State:\n"
        "        def _h(self):\n"
        "            return 1\n"
        "\n"
        "        def run(self):\n"
        "            return self._h()\n"
    )
    assert _check(m=source) == (["m.py:3 Alert.State._h (only caller: Alert.State.run)"], [])


def test_a_method_of_a_class_in_a_function_names_its_method_as_caller() -> None:
    source = (
        "def handler():\n"
        "    class Handler:\n"
        "        def run(self):\n"
        "            return self._h()\n"
        "\n"
        "        def _h(self):\n"
        "            return 1\n"
        "\n"
        "    return Handler\n"
    )
    assert _check(m=source) == (
        ["m.py:6 handler.Handler._h (only caller: handler.Handler.run)"],
        [],
    )
    # Used at the body the class is defined in: class level for the method.
    source = source.replace("    return Handler\n", "    return Handler()._h\n")
    assert _check(m=source) == ([], [])


def test_the_lists_are_sorted() -> None:
    source = "def _b():\n    pass\n\n\ndef _a():\n    pass\n"
    assert _check(m=source) == ([], ["m.py:1 _b (no caller)", "m.py:5 _a (no caller)"])
    assert _check(z="def _a():\n    pass\n", a="def _a():\n    pass\n")[1] == [
        "a.py:1 _a (no caller)",
        "z.py:1 _a (no caller)",
    ]


def test_a_bare_name_in_another_module_is_that_module_s_own() -> None:
    # Two modules, each with its own single-use `_h`: both found.
    a = "def _h():\n    return 1\n\n\ndef f():\n    return _h()\n"
    b = "def _h():\n    return 2\n\n\ndef g():\n    return _h()\n"
    assert _check(a=a, b=b) == (["a.py:1 _h (only caller: f)", "b.py:1 _h (only caller: g)"], [])
    # A local of that name elsewhere is no reference either.
    local = "def g():\n    _h = 1\n    return _h\n"
    assert _check(a=a, b=local) == (["a.py:1 _h (only caller: f)"], [])
    # Imported, the name is this one: the import exempts.
    imported = "from a import _h\n\n\ndef g():\n    return _h()\n"
    assert _check(a=a, b=imported) == ([], [])
    # Nor is a method reached by a bare name from elsewhere.
    method = "class C:\n    def run(self):\n        return self._h()\n\n    def _h(self):\n        return 1\n"
    assert _check(m=method, b=local) == (["m.py:5 C._h (only caller: C.run)"], [])


def test_a_class_base_keyword_or_decorator_is_a_class_level_reference() -> None:
    head = "def _make():\n    return object\n\n\n"
    tail = "\n\ndef f():\n    return _make()\n"
    for cls in (
        "class C(_make()):\n    pass\n",
        "class C(metaclass=_make()):\n    pass\n",
        "@_make\nclass C:\n    pass\n",
    ):
        assert _check(m=head + cls + tail) == ([], []), cls


def test_another_thing_imported_under_the_name_is_no_reference() -> None:
    source = (
        "def _h():\n    return 1\n\n\n"
        "def f():\n    return _h()\n\n\n"
        "def g():\n    import os as _h\n\n    return _h\n"
    )
    assert _check(m=source) == (["m.py:1 _h (only caller: f)"], [])


def test_an_async_method_counts_as_a_definition_in_a_class() -> None:
    source = (
        "class A:\n"
        "    def run(self):\n"
        "        return self._h()\n"
        "\n"
        "    def _h(self):\n"
        "        return 0\n"
        "\n"
        "\n"
        "class B(A):\n"
        "    async def _h(self):\n"
        "        return 1\n"
    )
    assert _check(m=source) == ([], [])


def test_an_async_override_in_a_test_class_is_a_hook() -> None:
    base = "class Log:\n    def recover(self):\n        return self._replay()\n\n    def _replay(self):\n        return 0\n"
    seam = "class Interleaved(Log):\n    async def _replay(self):\n        return 1\n"
    assert violations({"log.py": base}, {"tests/t.py": seam}) == ([], [])


def test_an_annotation_holds_no_reference() -> None:
    source = (
        "from typing import Annotated\n\n\n"
        "def _h():\n    return 1\n\n\n"
        "def f():\n    def g(x: Annotated[int, _h], /, *y: _h) -> _h:\n        pass\n\n"
        "    return _h()\n"
    )
    assert _check(m=source) == (["m.py:4 _h (only caller: f)"], [])


def test_a_def_under_a_module_level_if_or_try_is_not_a_candidate() -> None:
    # Deliberate: a def chosen at import time (a platform branch, an optional
    # import's fallback) is not a module body's def; folding it would move
    # the choice into the caller.
    tail = "\n\ndef f():\n    return _h()\n"
    for guarded in (
        "if True:\n    def _h():\n        return 1\n",
        "try:\n    pass\nexcept ImportError:\n    def _h():\n        return 1\n",
    ):
        assert _check(m=guarded + tail) == ([], []), guarded


def test_a_test_class_with_a_private_method_names_its_bases() -> None:
    src = {"log.py": "class Log:\n    pass\n"}

    def refused(test: str) -> list[str]:
        return unresolved_bases(src, {"tests/t.py": test})

    # A parameter, a call, `type(...)`: the guard could not see an override.
    for base in ("base", "make()", "type('X', (), {})", "base[int]", "box.base"):
        test = f"def _logging(base):\n    class Logged({base}):\n        def _h(self):\n            pass\n"
        assert refused(test) == [f"tests/t.py:2 Logged (base: {base})"], base
        asynchronous = test.replace("def _h", "async def _h")
        assert refused(asynchronous) == [f"tests/t.py:2 Logged (base: {base})"], base
    # A known class, an imported name, a module's class, a generic, a builtin.
    for test in (
        "class A(Log):\n    def _h(self):\n        pass\n",
        "from hypothesis.stateful import RuleBasedStateMachine\n\n\n"
        "class A(RuleBasedStateMachine):\n    def _h(self):\n        pass\n",
        "import hypothesis.stateful\n\n\n"
        "class A(hypothesis.stateful.RuleBasedStateMachine):\n    def _h(self):\n        pass\n",
        "import hypothesis.stateful as machines\n\n\n"
        "class A(machines.RuleBasedStateMachine):\n    def _h(self):\n        pass\n",
        "class A(snap.Log):\n    def _h(self):\n        pass\n",
        "class A(Log[int]):\n    def _h(self):\n        pass\n",
        "class A(Exception):\n    async def _h(self):\n        pass\n",
    ):
        assert refused(test) == [], test
    # Only a private method makes a class a possible hook.
    assert (
        refused("def f(base):\n    class A(base):\n        def run(self):\n            pass\n")
        == []
    )
    assert (
        refused("def f(base):\n    class A(base):\n        def __init__(self):\n            pass\n")
        == []
    )


def test_an_attribute_reaches_what_mypy_resolves_its_receiver_to() -> None:
    helper = "def _h():\n    return 1\n\n\ndef f():\n    return _h()\n"
    method = "class C:\n    def run(self):\n        return self._h()\n\n    def _h(self):\n        return 1\n"
    found_helper = "a.py:1 _h (only caller: f)"
    found_method = "a.py:5 C._h (only caller: C.run)"
    # Through a subclass: mypy names it by the subclass, the guard follows.
    for receiver in ("self", "cls"):
        head = "    @classmethod\n" if receiver == "cls" else ""
        sub = (
            f"from a import C\n\n\nclass D(C):\n{head}    def g({receiver}):\n"
            f"        return {receiver}._h()\n"
        )
        assert _check(a=method, b=sub) == ([], []), receiver
        sub = sub.replace("class D(C)", "class E(C):\n    pass\n\n\nclass D(E)")
        assert _check(a=method, b=sub) == ([], []), receiver
    # An unrelated class's `self._h` is not C's, nor a module function:
    # mypy names the member it looked for, `b.D._h`, which no candidate is.
    other = "class D:\n    def _x(self):\n        return self._h()\n"
    for target, found in ((helper, found_helper), (method, found_method)):
        sources = {"a.py": target, "b.py": other}
        assert violations(sources)[0] == [found], target
        assert unresolved(sources) == []
    # A module, by any name it is imported as: its own function only.
    for imported in ("import a as m", "import a", "from pkg import a as m"):
        name = "a" if imported == "import a" else "m"
        other = f"{imported}\n\n\ndef g():\n    return {name}._h()\n"
        sources = {"a.py": helper, "pkg/__init__.py": "", "pkg/a.py": helper, "b.py": other}
        mine = "pkg/a.py" if "pkg" in imported else "a.py"
        theirs = "a.py" if mine == "pkg/a.py" else "pkg/a.py"
        assert violations(sources) == ([f"{theirs}:1 _h (only caller: f)"], []), imported
    # A class defined in a function: mypy names it with its line.
    made = (
        "def handler():\n"
        "    class Handler:\n"
        "        def run(self):\n"
        "            return self._r()\n"
        "\n"
        "        def _r(self):\n"
        "            return 1\n"
        "\n"
        "    return Handler\n"
    )
    assert _check(m=made) == (["m.py:6 handler.Handler._r (only caller: handler.Handler.run)"], [])
