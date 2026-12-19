"""Code style: a private helper used by one function is a closure inside it.

AGENTS.md ("Code style") and ADR 0066: "a function used by one function only
is a closure inside it, not a module-level helper". Held by reviewers alone,
the rule leaks: each helper looks harmless on its own. So this module is the
checker, an AST scan of every `*.py` under `gregoreo/` (tests and bench are
not scanned, and their references do not count).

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
  override, or a base or Protocol hook); a candidate referenced from more
  than one function, from module or class level, or from another module.

Why an AST scan and not a linter: no linter knows "one caller", and the
scan needs no dependency, as tests/test_architecture.py's.
"""

import ast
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


def _is_candidate(name: str) -> bool:
    return name.startswith("_") and not name.startswith("__")


def _scan(path: str, tree: ast.Module, found: dict) -> None:
    """Add one module's candidates, references, methods and function names to `found`."""
    functions = (ast.FunctionDef, ast.AsyncFunctionDef)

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
                    # The node itself, not its id(): a tree scanned earlier may be
                    # freed, and a later class could reuse its id.
                    found["methods"].setdefault(child.name, set()).add(node)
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
        name = None
        if isinstance(node, ast.Name):
            name = node.id
        elif isinstance(node, ast.Attribute):
            name = node.attr
        elif isinstance(node, ast.alias):
            name = node.asname or node.name
        if name is not None:
            found["references"].setdefault(name, []).append(_Reference(path, inside, loose))
        for child in ast.iter_child_nodes(node):
            visit(child, prefix, inside, loose, False)

    for child in tree.body:
        visit(child, "", (), False, True)


def violations(sources: dict[str, str]) -> tuple[list[str], list[str]]:
    """(used by one function, used by nothing) over `sources`, path to text, each sorted."""
    found = {"candidates": [], "references": {}, "methods": {}, "names": {}}
    for path, source in sources.items():
        _scan(path, ast.parse(source, path), found)
    one, unused = [], []
    for candidate in found["candidates"]:
        node = candidate.node
        if node.decorator_list or len(found["methods"].get(node.name, ())) > 1:
            continue
        references = found["references"].get(node.name, [])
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


def _package() -> dict[str, str]:
    found = sorted((ROOT / "gregoreo").rglob("*.py"))
    return {str(p.relative_to(ROOT)): p.read_text(encoding="utf-8") for p in found}


# --- the package -----------------------------------------------------------------


def test_a_private_helper_used_by_one_function_is_a_closure():
    one, _ = violations(_package())
    assert one == [], f"{len(one)} to fold into their only caller:\n" + "\n".join(one)


def test_no_private_helper_is_left_unused():
    _, unused = violations(_package())
    assert unused == [], f"{len(unused)} unused:\n" + "\n".join(unused)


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


def test_an_override_is_seen_however_many_modules_are_scanned():
    # Classes were once told apart by id(), and a scanned module's tree may be
    # freed before the next is parsed, so a later class reused an id and two
    # classes counted as one: an override reported as foldable, now and then.
    base = "class Base:\n    def run(self):\n        return self._decide()\n\n    def _decide(self):\n        return 0\n"
    children = {
        f"c{i}": f"class C{i}:\n    def _decide(self):\n        return {i}\n" for i in range(200)
    }
    for name, child in children.items():
        assert _check(a=base, **{name: child}) == ([], []), name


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
