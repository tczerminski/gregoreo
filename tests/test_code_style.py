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
- A **reference** is every `ast.Name` whose `id` is the name, every
  `ast.Attribute` whose `attr` is the name, and every name an import brings
  in, anywhere in `gregoreo/`. Matching by name alone is deliberately
  conservative: a same-named attribute elsewhere counts as a reference and
  exempts the candidate. A reference inside the candidate itself (recursion)
  is not a caller.
- **Used by one function:** every reference lies in the body of one and the
  same function F, in the candidate's own module (a function nested in F
  counts as inside F), and none lies at module or class level, in a
  decorator, a default value or an annotation. The fix: fold the candidate
  into F as a closure.
- **Used by nothing:** a candidate with no reference is dead code. The fix:
  remove it.
- **Exempt by rule, never by name:** a decorated candidate (any decorator);
  a name defined as a method in more than one class of `gregoreo/` (an
  override, or a base or Protocol hook); a method a class in `tests/`
  overrides, directly or through other test classes, its bases matched by
  simple name (a seam a test hooks into, not a single-use helper); a
  candidate referenced from more than one function, from module or class
  level, or from another module.
- A class is told apart by its module's path and its place in it, never by
  `id()`: a scanned tree may be freed and a later class reuse its id.

Why an AST scan and not a linter: no linter knows "one caller", and the
scan needs no dependency, as tests/test_architecture.py's.
"""

import ast
import builtins
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


@dataclass(frozen=True)
class _Candidate:
    path: str
    node: ast.FunctionDef | ast.AsyncFunctionDef
    qualname: str
    # The functions the candidate's module or class body lies inside (a
    # class defined in a function): empty for a module's or a top class's.
    inside: tuple[ast.AST, ...]


@dataclass(frozen=True)
class _Reference:
    path: str
    # The functions whose bodies hold the reference, outermost first.
    inside: tuple[ast.AST, ...]
    # In a decorator, a default value or an annotation: evaluated where the
    # function is defined, so never inside one caller.
    loose: bool
    # What the name can reach, by how it is written:
    # - "name": a bare name, a module's own: from another module it reaches
    #   a function only through an import, whose name exempts already;
    # - "self": `self._x` or `cls._x`, a method of some class;
    # - a module's path: `m._x` with `m` an imported module of the scan,
    #   that module's function;
    # - "any": an import's name or any other attribute (`x._h`, `super()._h`),
    #   conservatively a method of any class or any module's function.
    via: str = "any"


def _is_candidate(name: str) -> bool:
    return name.startswith("_") and not name.startswith("__")


def _scan(path: str, tree: ast.Module, found: dict) -> None:
    """Add one module's candidates, references, methods and function names to `found`."""
    functions = (ast.FunctionDef, ast.AsyncFunctionDef)
    # The names this module binds to a module of the scan, by import.
    modules = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import | ast.ImportFrom):
            for alias in node.names:
                if isinstance(node, ast.ImportFrom):
                    dotted = f"{node.module}.{alias.name}"
                else:
                    dotted = alias.name if alias.asname else alias.name.split(".")[0]
                stem = dotted.replace(".", "/")
                for module in (f"{stem}.py", f"{stem}/__init__.py"):
                    if module in found["paths"]:
                        modules[alias.asname or dotted.split(".")[-1]] = module

    def visit(node, prefix, inside, loose, defining):
        """`defining`: the node is a direct child of a module or class body."""
        if isinstance(node, functions):
            found["names"][node] = prefix + node.name
            if defining and _is_candidate(node.name):
                found["candidates"].append(_Candidate(path, node, prefix + node.name, inside))
            args = node.args
            arguments = (*args.posonlyargs, *args.args, *args.kwonlyargs, args.vararg, args.kwarg)
            outside = [
                *node.decorator_list,
                *args.defaults,
                *(default for default in args.kw_defaults if default is not None),
                *(a.annotation for a in arguments if a is not None and a.annotation is not None),
                *([node.returns] if node.returns is not None else []),
            ]
            for child in outside:
                visit(child, prefix, inside, True, False)
            for child in node.body:
                visit(child, prefix + node.name + ".", (*inside, node), loose, False)
            return
        if isinstance(node, ast.ClassDef):
            for child in node.body:
                if isinstance(child, functions):
                    found["methods"].setdefault(child.name, set()).add(_class_key(path, node))
            for child in (*node.decorator_list, *node.bases, *node.keywords):
                visit(child, prefix, inside, loose, False)
            for child in node.body:
                visit(child, prefix + node.name + ".", inside, loose, True)
            return
        if isinstance(node, ast.AnnAssign):
            visit(node.annotation, prefix, inside, True, False)
            for child in (node.target, node.value):
                if child is not None:
                    visit(child, prefix, inside, loose, False)
            return
        name, via = None, "any"
        if isinstance(node, ast.Name):
            name, via = node.id, "name"
        elif isinstance(node, ast.Attribute):
            name = node.attr
            if isinstance(node.value, ast.Name):
                receiver = node.value.id
                via = "self" if receiver in ("self", "cls") else modules.get(receiver, "any")
        elif isinstance(node, ast.alias):
            name = node.asname or node.name
        if name is not None:
            found["references"].setdefault(name, []).append(_Reference(path, inside, loose, via))
        for child in ast.iter_child_nodes(node):
            visit(child, prefix, inside, loose, False)

    for child in tree.body:
        visit(child, "", (), False, True)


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
    (`KeepAll(Reference)`, `Reference(KeepingLog)`, `KeepingLog(TenantLog)`),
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
        root = base
        while isinstance(root, ast.Attribute):
            root = root.value
        return base.attr in classes or (isinstance(root, ast.Name) and root.id in imported)
    if isinstance(base, ast.Name):
        return base.id in classes or base.id in imported or base.id in vars(builtins)
    return False  # a call, `type(...)`: nothing to name


def unresolved_bases(sources: dict[str, str], hooks: dict[str, str]) -> list[str]:
    """Each class in `hooks` (tests/) that defines a private method while a base
    of it is neither a class of `sources` or `hooks` nor a name its module
    imports (or a builtin): the guard finds overrides by the bases' simple
    names, so a base held in a parameter, an alias or a call would hide one.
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


def _reaches(reference: _Reference, path: str, owner: str | None) -> bool:
    """Whether a reference can name the candidate at `path`, a method of
    `owner` or, with no owner, a module function."""
    if reference.via == "name":
        return reference.path == path
    if reference.via == "self":
        return owner is not None
    if reference.via != "any":
        return owner is None and reference.via == path
    return True


def violations(
    sources: dict[str, str], hooks: dict[str, str] | None = None
) -> tuple[list[str], list[str]]:
    """(used by one function, used by nothing) over `sources`, path to text, each
    sorted; `hooks`, path to text (tests/), are read only for the methods their
    classes override."""
    found = {"candidates": [], "references": {}, "methods": {}, "names": {}, "paths": set(sources)}
    for path, source in sources.items():
        _scan(path, ast.parse(source, path), found)
    overridden = _overridden(hooks or {})
    one, unused = [], []
    for candidate in found["candidates"]:
        node = candidate.node
        if node.decorator_list or len(found["methods"].get(node.name, ())) > 1:
            continue
        # A method a test class overrides is a hook: its class by simple name.
        owner = candidate.qualname.split(".")[-2] if "." in candidate.qualname else None
        if (owner, node.name) in overridden:
            continue
        references = [
            r for r in found["references"].get(node.name, []) if _reaches(r, candidate.path, owner)
        ]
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


def _package(directory: str = "gregoreo") -> dict[str, str]:
    found = sorted((ROOT / directory).rglob("*.py"))
    return {str(p.relative_to(ROOT)): p.read_text(encoding="utf-8") for p in found}


# --- the package -----------------------------------------------------------------


def test_a_private_helper_used_by_one_function_is_a_closure():
    one, _ = violations(_package(), _package("tests"))
    assert one == [], f"{len(one)} to fold into their only caller:\n" + "\n".join(one)


def test_no_private_helper_is_left_unused():
    _, unused = violations(_package(), _package("tests"))
    assert unused == [], f"{len(unused)} unused:\n" + "\n".join(unused)


def test_every_test_class_with_a_private_method_names_its_bases():
    # Name the base as the class it is: `class Logged(Handler)`, not a base
    # held in a variable, so the guard sees what a test overrides.
    wrong = unresolved_bases(_package(), _package("tests"))
    assert wrong == [], "\n".join(wrong)


def test_the_scan_reaches_every_process():
    # A package the scan skipped would pass by being unread.
    paths = set(_package())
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


def test_a_module_helper_with_one_caller_is_found():
    source = "def _h():\n    return 1\n\n\ndef f():\n    return _h()\n"
    assert _check(m=source) == (["m.py:1 _h (only caller: f)"], [])


def test_a_method_with_one_caller_is_found_by_attribute():
    source = (
        "class C:\n"
        "    def run(self):\n"
        "        return self._h()\n"
        "\n"
        "    def _h(self):\n"
        "        return 1\n"
    )
    assert _check(m=source) == (["m.py:5 C._h (only caller: C.run)"], [])


def test_an_async_helper_is_a_candidate():
    source = "async def _h():\n    return 1\n\n\nasync def f():\n    return await _h()\n"
    assert _check(m=source) == (["m.py:1 _h (only caller: f)"], [])


def test_a_helper_with_no_reference_is_unused():
    assert _check(m="def _h():\n    return 1\n") == ([], ["m.py:1 _h (no caller)"])


def test_recursion_alone_is_not_a_caller():
    source = "def _h(n):\n    return _h(n - 1) if n else 0\n"
    assert _check(m=source) == ([], ["m.py:1 _h (no caller)"])
    source += "\n\ndef f():\n    return _h(3)\n"
    assert _check(m=source) == (["m.py:1 _h (only caller: f)"], [])


def test_a_function_nested_in_the_caller_counts_as_the_caller():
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


def test_sibling_closures_calling_each_other_inside_the_caller_count_as_the_caller():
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


def test_two_callers_exempt():
    source = (
        "def _h():\n    return 1\n\n\ndef f():\n    return _h()\n\n\ndef g():\n    return _h()\n"
    )
    assert _check(m=source) == ([], [])


def test_a_module_level_table_exempts():
    source = "def _h():\n    return 1\n\n\nTABLE = {'h': _h}\n\n\ndef f():\n    return _h()\n"
    assert _check(m=source) == ([], [])


def test_a_class_level_reference_exempts():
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


def test_a_decorated_helper_is_exempt():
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


def test_a_reference_in_a_decorator_default_or_annotation_exempts():
    # Each beside a call in the same function `f`, so only the place exempts:
    # inside `f`'s body, on a function nested in it, and at module level.
    head = "def _h():\n    return 1\n\n\n"
    for loose in (
        "def f():\n    @_h\n    def g():\n        pass\n\n    return _h()\n",
        "def f():\n    def g(x=_h):\n        pass\n\n    return _h()\n",
        "def f():\n    def g(*, x=_h):\n        pass\n\n    return _h()\n",
        "def f():\n    def g(x: _h):\n        pass\n\n    return _h()\n",
        "def f():\n    def g(*x: _h):\n        pass\n\n    return _h()\n",
        "def f():\n    def g() -> _h:\n        pass\n\n    return _h()\n",
        "def f():\n    x: _h = 1\n    return _h() + x\n",
        "@_h\ndef f():\n    return _h()\n",
        "def f(x=_h):\n    return _h()\n",
    ):
        assert _check(m=head + loose) == ([], []), loose


def test_a_method_in_two_classes_is_an_override_and_exempt():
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


def test_a_method_in_two_classes_of_two_modules_is_exempt():
    base = "class Base:\n    def run(self):\n        return self._decide()\n\n    def _decide(self):\n        return 0\n"
    child = "class Child:\n    def _decide(self):\n        return 1\n"
    assert _check(a=base, b=child) == ([], [])


def test_a_class_is_told_apart_by_its_place_not_its_object():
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
    child = "class Child:\n    def run(self):\n        return 1\n\n    def _decide(self):\n        return 1\n"
    assert _check(a=base, b=child) == ([], [])


def test_a_method_a_test_class_overrides_is_a_hook():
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


def test_a_reference_from_another_module_exempts():
    helper = "def _h():\n    return 1\n\n\ndef f():\n    return _h()\n"
    other = "def g(m):\n    return m._h()\n"
    assert _check(a=helper, b=other) == ([], [])
    other = "from a import _h\n"
    assert _check(a=helper, b=other) == ([], [])
    # Called from one function of another module only: still not foldable.
    other = "def g(m):\n    return m._h()\n"
    assert _check(a="def _h():\n    return 1\n", b=other) == ([], [])


def test_a_same_named_attribute_elsewhere_exempts():
    # Conservative by design: matching by name cannot tell two `_h` apart.
    helper = "def _h():\n    return 1\n\n\ndef f():\n    return _h()\n"
    other = "class C:\n    def g(self, x):\n        return x._h\n"
    assert _check(a=helper, b=other) == ([], [])


def test_an_imported_name_counts_as_a_reference():
    source = "def _h():\n    return 1\n\n\ndef f():\n    from os import _h\n    return _h\n"
    assert _check(m=source) == (["m.py:1 _h (only caller: f)"], [])


def test_dunders_and_public_names_are_not_candidates():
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


def test_a_nested_function_is_not_a_candidate():
    # A closure already is what the rule asks for.
    source = "def f():\n    def _g():\n        return 1\n\n    return _g()\n"
    assert _check(m=source) == ([], [])


def test_a_method_of_a_nested_class_is_a_candidate():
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


def test_a_method_of_a_class_in_a_function_names_its_method_as_caller():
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


def test_the_lists_are_sorted():
    source = "def _b():\n    pass\n\n\ndef _a():\n    pass\n"
    assert _check(m=source) == ([], ["m.py:1 _b (no caller)", "m.py:5 _a (no caller)"])
    assert _check(z="def _a():\n    pass\n", a="def _a():\n    pass\n")[1] == [
        "a.py:1 _a (no caller)",
        "z.py:1 _a (no caller)",
    ]


def test_a_bare_name_in_another_module_is_that_module_s_own():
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


def test_a_class_base_keyword_or_decorator_is_a_class_level_reference():
    head = "def _make():\n    return object\n\n\n"
    tail = "\n\ndef f():\n    return _make()\n"
    for cls in (
        "class C(_make()):\n    pass\n",
        "class C(metaclass=_make()):\n    pass\n",
        "@_make\nclass C:\n    pass\n",
    ):
        assert _check(m=head + cls + tail) == ([], []), cls


def test_an_import_alias_is_a_reference_by_its_new_name():
    source = (
        "def _h():\n    return 1\n\n\n"
        "def f():\n    return _h()\n\n\n"
        "def g():\n    import os as _h\n"
    )
    assert _check(m=source) == ([], [])


def test_an_async_method_counts_as_a_definition_in_a_class():
    source = (
        "class A:\n"
        "    def run(self):\n"
        "        return self._h()\n"
        "\n"
        "    def _h(self):\n"
        "        return 0\n"
        "\n"
        "\n"
        "class B:\n"
        "    async def _h(self):\n"
        "        return 1\n"
    )
    assert _check(m=source) == ([], [])


def test_an_async_override_in_a_test_class_is_a_hook():
    base = "class Log:\n    def recover(self):\n        return self._replay()\n\n    def _replay(self):\n        return 0\n"
    seam = "class Interleaved(Log):\n    async def _replay(self):\n        return 1\n"
    assert violations({"log.py": base}, {"tests/t.py": seam}) == ([], [])


def test_a_positional_only_annotation_is_loose():
    source = "def _h():\n    return 1\n\n\ndef f():\n    def g(x: _h, /):\n        pass\n\n    return _h()\n"
    assert _check(m=source) == ([], [])


def test_a_def_under_a_module_level_if_or_try_is_not_a_candidate():
    # Deliberate: a def chosen at import time (a platform branch, an optional
    # import's fallback) is not a module body's def; folding it would move
    # the choice into the caller.
    tail = "\n\ndef f():\n    return _h()\n"
    for guarded in (
        "if True:\n    def _h():\n        return 1\n",
        "try:\n    pass\nexcept ImportError:\n    def _h():\n        return 1\n",
    ):
        assert _check(m=guarded + tail) == ([], []), guarded


def test_a_test_class_with_a_private_method_names_its_bases():
    src = {"log.py": "class Log:\n    pass\n"}

    def refused(test: str) -> list[str]:
        return unresolved_bases(src, {"tests/t.py": test})

    # A parameter, a call, `type(...)`: the guard could not see an override.
    for base in ("base", "make()", "type('X', (), {})", "base[int]"):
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


def test_an_attribute_reaches_by_its_receiver():
    helper = "def _h():\n    return 1\n\n\ndef f():\n    return _h()\n"
    method = "class C:\n    def run(self):\n        return self._h()\n\n    def _h(self):\n        return 1\n"
    found_helper = "a.py:1 _h (only caller: f)"
    found_method = "a.py:5 C._h (only caller: C.run)"
    # `self._h`, `cls._h`: a method, never a module function.
    for receiver in ("self", "cls"):
        other = f"class D:\n    def g(self):\n        return {receiver}._h()\n"
        assert _check(a=helper, b=other) == ([found_helper], []), receiver
        assert _check(a=method, b=other) == ([], []), receiver
    # An imported module of the scan: its own function only.
    for imported in ("import a as m", "from pkg import a as m", "import a"):
        name = "a" if imported == "import a" else "m"
        other = f"{imported}\n\n\ndef g():\n    return {name}._h()\n"
        sources = {"a.py": helper, "pkg/a.py": helper, "b.py": other}
        mine = "pkg/a.py" if "pkg" in imported else "a.py"
        theirs = "a.py" if mine == "pkg/a.py" else "pkg/a.py"
        assert violations(sources) == ([f"{theirs}:1 _h (only caller: f)"], []), imported
        sources = {"a.py": method, "pkg/a.py": "", "b.py": other}
        assert violations(sources) == ([found_method], []), imported
    # A package's `__init__`, imported by its name.
    other = "from pkg import a as m\n\n\ndef g():\n    return m._h()\n"
    sources = {"pkg/a/__init__.py": helper, "c.py": method, "b.py": other}
    assert violations(sources) == (["c.py:5 C._h (only caller: C.run)"], [])
    # `import pkg.a` binds `pkg`, not `a`: a parameter named `a` is no module.
    other = "import pkg.a\n\n\ndef g(a):\n    return a._h()\n"
    assert violations({"a.py": helper, "pkg/a.py": "", "b.py": other}) == ([], [])
    # Any other receiver (a variable, a call, a name bound to no scanned
    # module) may be either.
    for expression in ("x._h()", "super()._h()", "os._h()"):
        other = f"import os\n\n\ndef g(x):\n    return {expression}\n"
        assert _check(a=helper, b=other) == ([], []), expression
        assert _check(a=method, b=other) == ([], []), expression
