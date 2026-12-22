"""Scenarios around the closure guard (tests/test_code_style.py): a second,
independently written checker it must agree with on the real package, the
pinned count behind each exemption, a biased fuzz with answers known by
construction, and a pin of the closures the write path defines per call.

The second checker walks up from each reference through a parent map, where
the guard walks down a recursive visit carrying its context: a shared bug
would have to be written twice, in two shapes. It resolves names without
mypy: a class's bases from the module's own classes and imports, followed
through re-exports, and `self._x` or `cls._x` to the methods of the class
whose method holds it and of that class's bases. Any other receiver
(`other._x`) it matches by name, where the guard has mypy's target: a
same-named method of an unrelated class reached that way makes it answer
"another module" or "two callers" where the guard says "one caller", which
the agreement test makes loud. A class is named by its whole scope, the
functions and classes it is defined in. A base it resolves is a dotted
chain of any length (`A`, `A.State`, `a.A.State`, `x.A.B.State` through
`import a as x`) whose first name is a class of the body the class is
defined in or of an enclosing block or function, else an import, else the
module's own; each attribute after it is followed through re-exports. A base
held in a variable (`Base = C`, `class D(Base)`) or a call neither checker
follows, so both flag a true override as a helper, loud rather than silent.
Two classes of one name in one function (`if x: class H` / `else: class
H`) are one class here and two for the guard; mypy refuses the second
definition, so the type gate holds that shape, not this agreement.

Not followed here, none in `gregoreo/` (absolute imports only): a relative
import (`from .a import _h as h` reaches nothing, so a's `_h` is flagged
where the guard sees a's caller); an aliased import never used (a use here,
none for the guard). A base named before its function's own class is an
answer here and a refusal by the guard; a parameter or a local variable
shadowing an enclosing function's class exempts silently in both, the type
gate refusing such a base.
"""

import ast
import re
from collections import Counter
from pathlib import Path

import pytest
from hypothesis import event, given, settings
from hypothesis import strategies as st

from tests.hypothesis_profiles import examples
from tests.test_code_style import package, violations

_FUNCTIONS = (ast.FunctionDef, ast.AsyncFunctionDef)


def _loose_children(node: ast.AST) -> list[ast.AST]:
    """A function's parts evaluated where it is defined: its decorators, its
    arguments (defaults and annotations) and its return annotation; an
    annotated assignment's annotation."""
    if isinstance(node, ast.AnnAssign):
        return [node.annotation]
    if not isinstance(node, _FUNCTIONS):
        return []
    return [*node.decorator_list, node.args, *([node.returns] if node.returns is not None else [])]


def classify(
    sources: dict[str, str], hooks: dict[str, str]
) -> tuple[Counter[str], list[str], list[str]]:
    """(why each candidate is or is not exempt, counted; used by one function;
    used by nothing), both lists in the guard's line format."""
    trees = {path: ast.parse(source, path) for path, source in sources.items()}
    parents: dict[ast.AST, ast.AST] = {}
    for tree in trees.values():
        for node in ast.walk(tree):
            for child in ast.iter_child_nodes(node):
                parents[child] = node

    def chain(node: ast.AST) -> tuple[list[ast.FunctionDef | ast.AsyncFunctionDef], bool]:
        """The functions whose bodies hold `node`, outermost first, and
        whether it lies in a loose part of a function."""
        functions: list[ast.FunctionDef | ast.AsyncFunctionDef] = []
        loose, child = False, node
        while child in parents:
            parent = parents[child]
            if any(child is part for part in _loose_children(parent)):
                loose = True
            elif isinstance(parent, _FUNCTIONS):
                functions.append(parent)
            child = parent
        return functions[::-1], loose

    def qualname(node: ast.AST) -> str:
        names = []
        while node in parents:
            if isinstance(node, (*_FUNCTIONS, ast.ClassDef)):
                names.append(node.name)
            node = parents[node]
        return ".".join(reversed(names))

    # The classes of the sources, each named in full by its whole scope, the
    # functions and classes it is defined in (`m.A.State`, `m.f.Handler`):
    # two `Handler`s of two functions of one module are two classes. The
    # guard names one in a function by mypy's `m.Handler@26` instead; both
    # tell the two apart, each its own way.
    # each one's bases, resolved here from the module's own names and its
    # imports (never mypy's), and the classes that define each method name.
    def dotted(path: str) -> str:
        return path.removesuffix(".py").removesuffix("/__init__").replace("/", ".")

    modules = {dotted(path): path for path in trees}
    class_of: dict[ast.ClassDef, str] = {}
    class_path: dict[ast.ClassDef, str] = {}
    for path, tree in trees.items():
        for node in ast.walk(tree):
            if isinstance(node, ast.ClassDef):
                # Through blocks too: a class under a function's `if` is
                # the function's, not the module's.
                chained, scope = [node.name], parents[node]
                while not isinstance(scope, ast.Module):
                    if isinstance(scope, (ast.ClassDef, *_FUNCTIONS)):
                        chained.append(scope.name)
                    scope = parents[scope]
                class_of[node] = ".".join([dotted(path), *reversed(chained)])
                class_path[node] = path
    known = set(class_of.values())

    def imported(tree: ast.Module) -> dict[str, str]:
        """Each name the module binds by an import, to what it names in full."""
        bound: dict[str, str] = {}
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module is not None:
                bound |= {a.asname or a.name: f"{node.module}.{a.name}" for a in node.names}
            elif isinstance(node, ast.Import):
                for a in node.names:
                    bound[a.asname or a.name.split(".")[0]] = (
                        a.name if a.asname else a.name.split(".")[0]
                    )
        return bound

    imports = {path: imported(tree) for path, tree in trees.items()}

    def followed(name: str) -> str:
        """`name` through the re-exports of the modules it passes (`pkg.X`
        imported into `pkg/__init__.py` from `pkg.mod`): the class it is."""
        seen = set()
        while name not in known and name not in seen:
            seen.add(name)
            module, _, last = name.rpartition(".")
            if module not in modules or last not in imports[modules[module]]:
                break
            name = imports[modules[module]][last]
        return name

    def resolved(path: str, node: ast.ClassDef, written: ast.expr) -> str | None:
        """A base as the class it names in full; None if this scan can't say
        (a call, a subscript of a subscript)."""
        named = written.value if isinstance(written, ast.Subscript) else written
        # A dotted chain of any length, `a.A.State` or `A.B.State`: its first
        # name resolved, then each attribute in turn, through re-exports.
        attributes = []
        while isinstance(named, ast.Attribute):
            attributes.append(named.attr)
            named = named.value
        if not isinstance(named, ast.Name):
            return None
        # A class of the body the class is defined in first (a sibling),
        # then of each enclosing body outward, then an import, then the
        # module's own. An outer class's body is searched too, where Python
        # would not look (a NameError at import, which the type gate refuses
        # first), so no valid program is answered otherwise.
        # A body's classes include those under its blocks (`if`, `try`,
        # `with`, a loop), never those of a function or class in it.
        name, scope = None, parents[node]
        while name is None and not isinstance(scope, ast.Module):
            todo = list(getattr(scope, "body", []))
            while todo:
                sibling = todo.pop(0)
                if isinstance(sibling, ast.ClassDef):
                    if sibling.name == named.id and name is None:
                        name = class_of[sibling]
                elif not isinstance(sibling, _FUNCTIONS):
                    todo += ast.iter_child_nodes(sibling)
            scope = parents[scope]
        if name is None:
            if named.id in imports[path]:
                name = followed(imports[path][named.id])
            else:
                name = f"{dotted(path)}.{named.id}"
        for attribute in reversed(attributes):
            name = followed(f"{name}.{attribute}")
        return name

    based_on: dict[str, set[str]] = {}
    defined_in: dict[str, list[str]] = {}
    for node, qualified in class_of.items():
        for written in node.bases:
            if (base_class := resolved(class_path[node], node, written)) is not None:
                based_on.setdefault(qualified, set()).add(base_class)
        for c in {c.name for c in node.body if isinstance(c, _FUNCTIONS)}:
            defined_in.setdefault(c, []).append(qualified)
    derived: dict[str, set[str]] = {}
    for subclass, bases_of in based_on.items():
        for named_base in bases_of:
            derived.setdefault(named_base, set()).add(subclass)

    def reached(owner: str, links: dict[str, set[str]]) -> set[str]:
        """`owner` and the classes `links` lead to from it, through any depth."""
        found = {owner}
        todo = list(links.get(owner, ()))
        while todo:
            if (linked := todo.pop()) not in found:
                found.add(linked)
                todo += links.get(linked, ())
        return found

    def an_override(owner: str, method: str) -> bool:
        """Whether another class of `owner`'s family (its ancestors and its
        descendants, named in full) defines `method` too: an override or the
        method it overrides. A same-named method of an unrelated class is
        neither, whatever the class is called."""
        related = reached(owner, based_on) | reached(owner, derived)
        return sum(name in related for name in defined_in.get(method, ())) > 1

    # Test classes: their bases by simple name, followed through each other.
    bases: dict[str, set[str]] = {}
    methods: dict[str, set[str]] = {}
    for path, source in hooks.items():
        for node in ast.walk(ast.parse(source, path)):
            if isinstance(node, ast.ClassDef):
                for base in node.bases:
                    named = base.value if isinstance(base, ast.Subscript) else base
                    name = getattr(named, "attr", None) or getattr(named, "id", None)
                    if name is not None:
                        bases.setdefault(node.name, set()).add(name)
                methods.setdefault(node.name, set()).update(
                    c.name for c in node.body if isinstance(c, _FUNCTIONS)
                )

    def hooked(owner: str, method: str) -> bool:
        for test_class, overriding in methods.items():
            if method not in overriding:
                continue
            seen, todo = set(), list(bases.get(test_class, ()))
            while todo:
                name = todo.pop()
                if name == owner:
                    return True
                if name not in seen:
                    seen.add(name)
                    todo += bases.get(name, ())
        return False

    def module_names(tree: ast.Module) -> dict[str, str]:
        """Each name the module binds to a scanned module, to its path."""
        bound = {}
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom):
                pairs = [(a.asname or a.name, f"{node.module}.{a.name}") for a in node.names]
            elif isinstance(node, ast.Import):
                pairs = [
                    (a.asname or a.name.split(".")[0], a.name if a.asname else a.name.split(".")[0])
                    for a in node.names
                ]
            else:
                continue
            for name, dotted in pairs:
                for candidate in (
                    dotted.replace(".", "/") + ".py",
                    dotted.replace(".", "/") + "/__init__.py",
                ):
                    if candidate in trees:
                        bound[name] = candidate
        return bound

    receivers = {path: module_names(tree) for path, tree in trees.items()}

    def reaches(ref_path: str, ref: ast.AST, path: str, owner: str | None) -> bool:
        """Whether `ref` may name the candidate of `path` (its class `owner`,
        None for a module function)."""
        method = owner is not None
        if isinstance(ref, ast.alias):
            # `from a import _h as h` names a's `_h`: a candidate of the
            # module imported from, never the importing module's own `_h`.
            statement = parents[ref]
            return (
                not method
                and isinstance(statement, ast.ImportFrom)
                and statement.module is not None
                and modules.get(statement.module) == path
            )
        if isinstance(ref, ast.Name):
            return ref_path == path  # elsewhere: that module's own name
        if isinstance(ref, ast.Attribute) and isinstance(ref.value, ast.Name):
            if ref.value.id in ("self", "cls"):
                # The class whose method holds it: the candidate's class or
                # one derived from it, so it inherits the candidate.
                enclosing = parents.get(ref)
                while enclosing is not None and not isinstance(enclosing, ast.ClassDef):
                    enclosing = parents.get(enclosing)
                return (
                    owner is not None
                    and enclosing is not None
                    and class_of[enclosing] in reached(owner, derived)
                )
            if ref.value.id in receivers[ref_path]:
                return not method and receivers[ref_path][ref.value.id] == path
        return True

    references: dict[str, list[tuple[str, ast.AST]]] = {}
    for path, tree in trees.items():
        for node in ast.walk(tree):
            if isinstance(node, ast.Name):
                references.setdefault(node.id, []).append((path, node))
            elif isinstance(node, ast.Attribute):
                references.setdefault(node.attr, []).append((path, node))
            elif isinstance(node, ast.alias):
                # By the name imported, not the one bound: `from a import _h as
                # h` names a's `_h`, from another module.
                references.setdefault(node.name, []).append((path, node))

    why: Counter[str] = Counter()
    one, unused = [], []
    for path, tree in trees.items():
        for node in ast.walk(tree):
            if not isinstance(node, _FUNCTIONS):
                continue
            parent = parents[node]
            if not isinstance(parent, (ast.Module, ast.ClassDef)) or node not in parent.body:
                continue
            if not node.name.startswith("_") or node.name.startswith("__"):
                continue
            owner = class_of[parent] if isinstance(parent, ast.ClassDef) else None
            where = f"{path}:{node.lineno} {qualname(node)}"
            if node.decorator_list:
                why["decorated"] += 1
                continue
            if owner is not None and an_override(owner, node.name):
                why["an override"] += 1
                continue
            if isinstance(parent, ast.ClassDef) and hooked(parent.name, node.name):
                why["overridden by a test class"] += 1
                continue
            depth = len(chain(node)[0])
            # A reason no fold applies (another module, a loose part, the
            # module or class level), or a function that calls it.
            outers: set[str | ast.FunctionDef | ast.AsyncFunctionDef] = set()
            for ref_path, ref in references.get(node.name, []):
                if not reaches(ref_path, ref, path, owner):
                    continue
                functions, loose = chain(ref)
                if any(f is node for f in functions):
                    continue  # recursion
                if ref_path != path:
                    outers.add("another module")
                elif loose:
                    outers.add("loose")
                elif len(functions) <= depth:
                    outers.add("module or class level")
                else:
                    outers.add(functions[depth])
            reasons = sorted(o for o in outers if isinstance(o, str))
            callers = [o for o in outers if not isinstance(o, str)]
            if not outers:
                why["no caller"] += 1
                unused.append(f"{where} (no caller)")
            elif reasons:
                why[reasons[0]] += 1
            elif len(callers) == 1:
                why["one caller"] += 1
                one.append(f"{where} (only caller: {qualname(callers[0])})")
            else:
                why["two callers"] += 1
    return why, sorted(one), sorted(unused)


def test_the_guard_agrees_with_a_second_checker_on_the_package() -> None:
    # The second checker resolves names from the source, the guard by mypy's
    # resolved targets. Where a name collides through a receiver other than
    # `self` or `cls`, only the guard tells them apart; once every helper is
    # folded, no such collision hides one, and the two agree exactly.
    sources, hooks = package(), package("tests")
    _, one, unused = classify(sources, hooks)
    assert violations(sources, hooks) == (one, unused)


def test_two_classes_of_one_simple_name_override_nothing() -> None:
    # An override is a class's tree, named in full: two unrelated classes of
    # one simple name (inner `State`s, as ADR 0066 asks for, or one per
    # module) with a private helper of one name are two helpers, each used
    # by one function. Both checkers, each its own way.
    nested = (
        "class A:\n"
        "    class State:\n"
        "        def run(self):\n"
        "            return self._h()\n"
        "\n"
        "        def _h(self):\n"
        "            return 0\n"
        "\n"
        "\n"
        "class B:\n"
        "    class State:\n"
        "        def run(self):\n"
        "            return self._h()\n"
        "\n"
        "        def _h(self):\n"
        "            return 1\n"
    )
    found = [
        "m.py:15 B.State._h (only caller: B.State.run)",
        "m.py:6 A.State._h (only caller: A.State.run)",
    ]
    assert violations({"m.py": nested}) == (found, [])
    assert classify({"m.py": nested}, {})[1:] == (found, [])
    alone = (
        "class State:\n"
        "    def run(self):\n"
        "        return self._h()\n"
        "\n"
        "    def _h(self):\n"
        "        return 0\n"
    )
    found = [
        "a.py:5 State._h (only caller: State.run)",
        "b.py:5 State._h (only caller: State.run)",
    ]
    assert violations({"a.py": alone, "b.py": alone}) == (found, [])
    assert classify({"a.py": alone, "b.py": alone}, {})[1:] == (found, [])
    # And the control: a subclass of one of them, in the other module,
    # overrides it, so neither is a helper.
    child = (
        "from a import State as Base\n\n\nclass State(Base):\n    def _h(self):\n        return 1\n"
    )
    assert violations({"a.py": alone, "b.py": child}) == ([], [])
    assert classify({"a.py": alone, "b.py": child}, {})[1:] == ([], [])


def test_two_classes_of_one_name_in_two_functions_override_nothing() -> None:
    # A class defined in a function is named by its whole scope: two `Handler`s,
    # one per factory function of a module, are two classes, and a private
    # helper of one name in each is two helpers, each used by one function.
    # Named by module and simple name alone, they would make each other an
    # override and exempt both.
    factories = (
        "def f():\n"
        "    class H:\n"
        "        def run(self):\n"
        "            return self._h()\n"
        "\n"
        "        def _h(self):\n"
        "            return 0\n"
        "\n"
        "    return H\n"
        "\n"
        "\n"
        "def g():\n"
        "    class H:\n"
        "        def run(self):\n"
        "            return self._h()\n"
        "\n"
        "        def _h(self):\n"
        "            return 1\n"
        "\n"
        "    return H\n"
    )
    found = [
        "m.py:17 g.H._h (only caller: g.H.run)",
        "m.py:6 f.H._h (only caller: f.H.run)",
    ]
    assert violations({"m.py": factories}) == (found, [])
    assert classify({"m.py": factories}, {})[1:] == (found, [])
    # The control: one such class alone is flagged too.
    alone = factories.split("\n\n\ndef g")[0] + "\n"
    found = ["m.py:6 f.H._h (only caller: f.H.run)"]
    assert violations({"m.py": alone}) == (found, [])
    assert classify({"m.py": alone}, {})[1:] == (found, [])


def test_a_base_s_helper_called_by_self_in_a_subclass_has_two_callers() -> None:
    # `self._h()` in a subclass's method reaches the base's `_h`: with the
    # base's own caller, two functions call it, and it stays a method.
    family = (
        "class C:\n"
        "    def run(self):\n"
        "        return self._h()\n"
        "\n"
        "    def _h(self):\n"
        "        return 1\n"
        "\n"
        "\n"
        "class D(C):\n"
        "    def go(self):\n"
        "        return self._h()\n"
    )
    assert violations({"m.py": family}) == ([], [])
    assert classify({"m.py": family}, {})[1:] == ([], [])
    # The control: the subclass's call alone is one caller, a fold into it
    # being what the rule asks.
    only_d = family.replace(
        "        return self._h()\n\n    def _h", "        return 0\n\n    def _h", 1
    )
    found = ["m.py:5 C._h (only caller: D.go)"]
    assert violations({"m.py": only_d}) == (found, [])
    assert classify({"m.py": only_d}, {})[1:] == (found, [])


def test_a_helper_imported_under_another_name_has_a_caller_elsewhere() -> None:
    # `from a import _h as h` in another module uses a's `_h` there: not a
    # single-use helper, for both checkers, though the name bound is `h`.
    helper = "def _h():\n    return 1\n\n\ndef f():\n    return _h()\n"
    elsewhere = "from a import _h as h\n\n\ndef g():\n    return h()\n"
    assert violations({"a.py": helper, "b.py": elsewhere}) == ([], [])
    assert classify({"a.py": helper, "b.py": elsewhere}, {})[1:] == ([], [])


def test_a_base_written_as_a_class_s_inner_class_is_followed() -> None:
    # `class B(A.State)`: the base is the module's own class A's inner State,
    # so B._h overrides A.State._h and neither is a helper.
    family = (
        "class A:\n"
        "    class State:\n"
        "        def run(self):\n"
        "            return self._h()\n"
        "\n"
        "        def _h(self):\n"
        "            return 0\n"
        "\n"
        "\n"
        "class B(A.State):\n"
        "    def _h(self):\n"
        "        return 1\n"
    )
    assert violations({"m.py": family}) == ([], [])
    assert classify({"m.py": family}, {})[1:] == ([], [])


def test_a_function_s_class_and_its_subclass_there_are_one_tree() -> None:
    # Two classes of one function, one the other's base, named by a bare
    # name: mypy exports no reference for such a base, so the guard reads it
    # from the source, as the second checker does. B._h overrides A._h:
    # neither is a helper.
    family = (
        "def f():\n"
        "    class A:\n"
        "        def run(self):\n"
        "            return self._h()\n"
        "\n"
        "        def _h(self):\n"
        "            return 0\n"
        "\n"
        "    class B(A):\n"
        "        def _h(self):\n"
        "            return 1\n"
        "\n"
        "    return B\n"
    )
    assert violations({"m.py": family}) == ([], [])
    assert classify({"m.py": family}, {})[1:] == ([], [])
    # The base's helper called by `self` in the subclass too: two callers.
    calling = family.replace(
        "    class B(A):\n        def _h(self):\n            return 1\n",
        "    class B(A):\n        def go(self):\n            return self._h()\n",
    )
    assert violations({"m.py": calling}) == ([], [])
    assert classify({"m.py": calling}, {})[1:] == ([], [])
    # The control: B unrelated to A, its call reaches nothing of A's.
    unrelated = calling.replace("class B(A):", "class B:")
    found = ["m.py:6 f.A._h (only caller: f.A.run)"]
    assert violations({"m.py": unrelated}) == (found, [])
    assert classify({"m.py": unrelated}, {})[1:] == (found, [])
    # In a nested function and under an `if`, the nearest enclosing
    # function's class is the base.
    nested = (
        "def f(x):\n"
        "    class A:\n"
        "        def run(self):\n"
        "            return self._h()\n"
        "\n"
        "        def _h(self):\n"
        "            return 0\n"
        "\n"
        "    def g():\n"
        "        if x:\n"
        "            class B(A):\n"
        "                def _h(self):\n"
        "                    return 1\n"
        "\n"
        "            return B\n"
        "        return A\n"
        "\n"
        "    return g\n"
    )
    assert violations({"m.py": nested}) == ([], [])
    assert classify({"m.py": nested}, {})[1:] == ([], [])


def test_a_local_base_is_the_nearest_enclosing_function_s_class() -> None:
    # Two enclosing functions each define a class A: B(A) in the inner one
    # derives from the inner A, as Python looks the name up, so the inner
    # A's helper is overridden and the outer A's, called by its own `run`
    # alone, is a helper used by one function.
    shadowed = (
        "def f():\n"
        "    class A:\n"
        "        def run(self):\n"
        "            return self._h()\n"
        "\n"
        "        def _h(self):\n"
        "            return 0\n"
        "\n"
        "    def g():\n"
        "        class A:\n"
        "            def run(self):\n"
        "                return self._h()\n"
        "\n"
        "            def _h(self):\n"
        "                return 1\n"
        "\n"
        "        class B(A):\n"
        "            def _h(self):\n"
        "                return 2\n"
        "\n"
        "        return B\n"
        "\n"
        "    return A, g\n"
    )
    found = ["m.py:6 f.A._h (only caller: f.A.run)"]
    assert violations({"m.py": shadowed}) == (found, [])
    assert classify({"m.py": shadowed}, {})[1:] == (found, [])


def test_a_local_base_is_the_class_of_its_name_not_the_function_s_first() -> None:
    # An unrelated class X comes first in the function: B(A) derives from A,
    # the class of the name written, so B._h overrides A._h and neither is a
    # helper. Taking any class of the function as the base would make B
    # X's subclass and report both helpers.
    family = (
        "def f():\n"
        "    class X:\n"
        "        pass\n"
        "\n"
        "    class A:\n"
        "        def run(self):\n"
        "            return self._h()\n"
        "\n"
        "        def _h(self):\n"
        "            return 0\n"
        "\n"
        "    class B(A):\n"
        "        def _h(self):\n"
        "            return 1\n"
        "\n"
        "    return X, B\n"
    )
    assert violations({"m.py": family}) == ([], [])
    assert classify({"m.py": family}, {})[1:] == ([], [])


def test_a_local_base_under_a_block_of_the_function_is_found() -> None:
    # The class a base names may sit under an `if`, a `try` or a `with` of
    # the function, as may its subclass: still the function's class, as
    # Python binds it, so B._h overrides A._h. Neither checker enters a
    # nested function or class to find it.
    head = "def f(x, cm):\n"
    a = (
        "class A:\n"
        "    def run(self):\n"
        "        return self._h()\n"
        "\n"
        "    def _h(self):\n"
        "        return 0\n"
    )
    b = "class B(A):\n    def _h(self):\n        return 1\n"

    def block(opening: str, body: str, closing: str = "") -> str:
        inner = "".join(f"        {line}\n" if line else "\n" for line in body.splitlines())
        return f"    {opening}\n{inner}{closing}"

    def flat(body: str) -> str:
        return "".join(f"    {line}\n" if line else "\n" for line in body.splitlines())

    for shape in (
        block("if x:", a) + "\n" + flat(b),
        block("if x:", a) + "\n" + block("if x:", b),
        block("try:", a, "    finally:\n        pass\n") + "\n" + block("with cm:", b),
        flat(a) + "\n" + block("with cm:", b),
    ):
        family = head + shape + "\n    return B\n"
        assert violations({"m.py": family}) == ([], []), family
        assert classify({"m.py": family}, {})[1:] == ([], []), family
    # The control: A inside a nested function is not the function's class,
    # so B's base is unfollowed and both helpers are reported, loud (Python
    # would raise a NameError there, and mypy refuses the base).
    hidden = (
        head
        + "    def g():\n"
        + "".join(f"        {line}\n" if line else "\n" for line in a.splitlines())
        + "\n        return A\n\n"
        + flat(b)
        + "\n    return g, B\n"
    )
    found = (["m.py:7 f.g.A._h (only caller: f.g.A.run)"], ["m.py:13 f.B._h (no caller)"])
    assert violations({"m.py": hidden}) == found
    assert classify({"m.py": hidden}, {})[1:] == found


def test_a_local_base_named_before_its_class_is_refused_by_the_guard() -> None:
    # `class B(A)` before the function's own `class A`: A is the function's
    # local, unbound when B is made (an UnboundLocalError at run time, which
    # mypy does not report). The guard refuses the module, naming the place,
    # rather than answer for a program that cannot run.
    early = (
        "def f():\n"
        "    class A:\n"
        "        pass\n"
        "\n"
        "    def g():\n"
        "        class B(A):\n"
        "            def _h(self):\n"
        "                return 1\n"
        "\n"
        "        class A:\n"
        "            def _h(self):\n"
        "                return 0\n"
        "\n"
        "        return B, A\n"
        "\n"
        "    return g, A\n"
    )
    with pytest.raises(ValueError, match=r"^m\.py:6 class B: ") as refused:
        violations({"m.py": early})
    assert str(refused.value) == (
        "m.py:6 class B: its base A is the function's class of line 10, "
        "named before it is defined (an UnboundLocalError at run time)"
    )
    # A class of an enclosing function defined after the inner function is
    # bound by the time the inner one runs: followed, not refused.
    later = (
        "def f():\n"
        "    def g():\n"
        "        class B(A):\n"
        "            def _h(self):\n"
        "                return 1\n"
        "\n"
        "        return B\n"
        "\n"
        "    class A:\n"
        "        def run(self):\n"
        "            return self._h()\n"
        "\n"
        "        def _h(self):\n"
        "            return 0\n"
        "\n"
        "    return g, A\n"
    )
    assert violations({"m.py": later}) == ([], [])
    assert classify({"m.py": later}, {})[1:] == ([], [])


def test_an_inner_class_of_a_function_s_class_is_named_by_its_own_line() -> None:
    # mypy names a class anywhere under a function by its line, an inner
    # class of a function's class too (`m.S@3`, not `m.A@2.S`): named
    # otherwise, its helper's one caller through `self` would reach nothing.
    inner = (
        "def f():\n"
        "    class A:\n"
        "        class S:\n"
        "            def run(self):\n"
        "                return self._h()\n"
        "\n"
        "            def _h(self):\n"
        "                return 0\n"
        "\n"
        "    return A\n"
    )
    found = ["m.py:7 f.A.S._h (only caller: f.A.S.run)"]
    assert violations({"m.py": inner}) == (found, [])
    assert classify({"m.py": inner}, {})[1:] == (found, [])
    # And a subclass in the function written `A.S` (a base mypy resolves,
    # by that line) overrides it.
    family = inner.replace(
        "    return A\n",
        "    class B(A.S):\n        def _h(self):\n            return 1\n\n    return B\n",
    )
    assert violations({"m.py": family}) == ([], [])
    assert classify({"m.py": family}, {})[1:] == ([], [])


def test_dotted_bases_of_any_length_are_followed() -> None:
    # `a.A.State` through `import a`, the same through `import a as x`, and
    # `A.B.State` of the module's own: each subclass's `_h` overrides the
    # inner class's, in both checkers.
    nested = (
        "class A:\n"
        "    class B:\n"
        "        class State:\n"
        "            def run(self):\n"
        "                return self._h()\n"
        "\n"
        "            def _h(self):\n"
        "                return 0\n"
        "\n"
        "    class State:\n"
        "        def run(self):\n"
        "            return self._h()\n"
        "\n"
        "        def _h(self):\n"
        "            return 0\n"
    )
    own = (
        f"{nested}\n\n"
        "class C(A.State):\n    def _h(self):\n        return 1\n\n\n"
        "class D(A.B.State):\n    def _h(self):\n        return 1\n"
    )
    assert violations({"a.py": own}) == ([], [])
    assert classify({"a.py": own}, {})[1:] == ([], [])
    for imported, written in (("import a", "a"), ("import a as x", "x")):
        child = (
            f"{imported}\n\n\n"
            f"class C({written}.A.State):\n    def _h(self):\n        return 1\n\n\n"
            f"class D({written}.A.B.State):\n    def _h(self):\n        return 1\n"
        )
        assert violations({"a.py": nested, "b.py": child}) == ([], []), imported
        assert classify({"a.py": nested, "b.py": child}, {})[1:] == ([], []), imported


def test_an_aliased_import_beside_the_module_s_own_helper_of_its_name() -> None:
    # `from a import _h as h` in b.py names a's `_h`, never b's own `_h`:
    # b's, called by g alone, is still a helper used by one function.
    helper = "def _h():\n    return 1\n\n\ndef f():\n    return _h()\n"
    elsewhere = (
        "from a import _h as h\n\n\ndef _h():\n    return 2\n\n\ndef g():\n    return _h() + h()\n"
    )
    found = ["b.py:4 _h (only caller: g)"]
    assert violations({"a.py": helper, "b.py": elsewhere}) == (found, [])
    assert classify({"a.py": helper, "b.py": elsewhere}, {})[1:] == (found, [])


def test_an_aliased_import_of_a_method_s_name_reaches_no_method() -> None:
    # `from a import _h as h` names a module-level `_h` of a (here a
    # variable a re-exports from c), never a method `C._h` of a: the method,
    # called by its own `run` alone, is still a helper used by one function.
    method = (
        "from c import _h\n\n\n"
        "class C:\n"
        "    def run(self):\n"
        "        return self._h()\n"
        "\n"
        "    def _h(self):\n"
        "        return 1\n"
    )
    sources = {
        "c.py": "_h = 1\n",
        "a.py": method,
        "b.py": "from a import _h as h\n\n\ndef g():\n    return h\n",
    }
    found = ["a.py:8 C._h (only caller: C.run)"]
    assert violations(sources) == (found, [])
    assert classify(sources, {})[1:] == (found, [])


def test_the_exemptions_are_counted() -> None:
    # How many private module and class functions each rule keeps out of
    # the guard once every single-use helper is folded (the fixpoint: a fold
    # can leave a helper whose callers were both folded into one outer, so
    # folding repeats until none is left); none is then used by one function
    # or by nothing. Pinned at that end state, so the folds on the way move
    # no pin but the one they fix. A count that moves later is a rule that
    # now reaches more or less than it did: read the diff before re-pinning.
    # Where several exempting references hold, the first of "another
    # module", "loose", "module or class level" counts. No private method of
    # the package overrides another's, so "an override" counts none.
    why, _, _ = classify(package(), package("tests"))
    assert why == {
        "decorated": 5,
        "overridden by a test class": 9,
        "loose": 2,
        "module or class level": 14,
        "two callers": 129,
    }, dict(why)


# --- a biased fuzz: modules whose answer is known by construction -------------

# Each shape is one helper `_hN` with its callers, in module a.py, another
# module b.py and a test module (hooks); the answer it must give, without the
# line: its only caller's name, "unused", None (exempt), or (helper, only
# caller) pairs for a shape of several helpers. The hostile
# ones are the guard's past and near misses: a same-named local or method
# elsewhere, recursion, a test class that overrides another class's method.
_SHAPES: dict[str, tuple[str, str, str, str | tuple[tuple[str, str], ...] | None]] = {
    "unused": ("def _hN():\n    return 1\n", "", "", "unused"),
    "one": ("def _hN():\n    return 1\n\n\ndef fN():\n    return _hN()\n", "", "", "fN"),
    "one, in sibling closures": (
        "def _hN():\n    return 1\n\n\n"
        "def fN():\n    def a():\n        return _hN()\n\n"
        "    def b():\n        return a() + _hN()\n\n    return b()\n",
        "",
        "",
        "fN",
    ),
    "two callers": (
        "def _hN():\n    return 1\n\n\ndef fN():\n    return _hN()\n\n\n"
        "def gN():\n    return _hN()\n",
        "",
        "",
        None,
    ),
    "recursion and one caller": (
        "def _hN(n):\n    return n and _hN(n - 1)\n\n\ndef fN():\n    return _hN(3)\n",
        "",
        "",
        "fN",
    ),
    "recursion only": ("def _hN(n):\n    return n and _hN(n - 1)\n", "", "", "unused"),
    "a table": (
        "def _hN():\n    return 1\n\n\nTABLE_N = (_hN,)\n\n\ndef fN():\n    return _hN()\n",
        "",
        "",
        None,
    ),
    "a default": ("def _hN():\n    return 1\n\n\ndef fN(x=_hN):\n    return _hN()\n", "", "", None),
    "decorated": (
        "import functools\n\n\n@functools.cache\ndef _hN():\n    return 1\n",
        "",
        "",
        None,
    ),
    "an untyped attribute elsewhere": (
        "def _hN():\n    return 1\n\n\ndef fN():\n    return _hN()\n",
        "def gN(m):\n    return m._hN()\n",
        "",
        "fN",
    ),
    "a subclass's self elsewhere": (
        "class CN:\n    def run(self):\n        return self._hN()\n\n    def _hN(self):\n        return 1\n",
        "from a import CN\n\n\nclass DN(CN):\n    def gN(self):\n        return self._hN()\n",
        "",
        None,
    ),
    "imported under another name elsewhere": (
        "def _hN():\n    return 1\n\n\ndef fN():\n    return _hN()\n",
        "from a import _hN as hN\n\n\ndef gN():\n    return hN()\n",
        "",
        None,
    ),
    "imported elsewhere": (
        "def _hN():\n    return 1\n\n\ndef fN():\n    return _hN()\n",
        "def gN():\n    from a import _hN\n\n    return _hN()\n",
        "",
        None,
    ),
    "a same-named local elsewhere": (
        "def _hN():\n    return 1\n\n\ndef fN():\n    return _hN()\n",
        "def gN():\n    _hN = 1\n    return _hN\n",
        "",
        "fN",
    ),
    "self._hN in another class elsewhere": (
        "def _hN():\n    return 1\n\n\ndef fN():\n    return _hN()\n",
        "class DN:\n    def gN(self):\n        return self._hN()\n",
        "",
        "fN",
    ),
    "a._hN through an import of the module": (
        "def _hN():\n    return 1\n\n\ndef fN():\n    return _hN()\n",
        "import a\n\n\ndef gN():\n    return a._hN()\n",
        "",
        None,
    ),
    "a method by an unrelated class's self elsewhere": (
        "class CN:\n    def run(self):\n        return self._hN()\n\n    def _hN(self):\n        return 1\n",
        "class DN:\n    def gN(self):\n        return self._hN()\n",
        "",
        "CN.run",
    ),
    "a method by an imported module elsewhere": (
        "class CN:\n    def run(self):\n        return self._hN()\n\n    def _hN(self):\n        return 1\n",
        "import a\n\n\ndef gN():\n    return a._hN()\n",
        "",
        "CN.run",
    ),
    "a method": (
        "class CN:\n    def run(self):\n        return self._hN()\n\n    def _hN(self):\n        return 1\n",
        "",
        "",
        "CN.run",
    ),
    "a method by a bare name elsewhere": (
        "class CN:\n    def run(self):\n        return self._hN()\n\n    def _hN(self):\n        return 1\n",
        "def gN():\n    return _hN()\n",
        "",
        "CN.run",
    ),
    "a method a subclass overrides elsewhere": (
        "class CN:\n    def run(self):\n        return self._hN()\n\n    def _hN(self):\n        return 1\n",
        "from a import CN\n\n\nclass DN(CN):\n    def _hN(self):\n        return 2\n",
        "",
        None,
    ),
    # Same name, no inheritance: no override, so each is judged by its callers.
    "a same-named method of an unrelated class elsewhere": (
        "class CN:\n    def run(self):\n        return self._hN()\n\n    def _hN(self):\n        return 1\n",
        "class DN:\n    def _hN(self):\n        return 2\n\n\nTABLE_N = (DN._hN,)\n",
        "",
        "CN.run",
    ),
    # A class of the same simple name, unrelated: its method overrides nothing.
    "a same-named class's same-named method elsewhere": (
        "class CN:\n    def run(self):\n        return self._hN()\n\n    def _hN(self):\n        return 1\n",
        "class CN:\n    def _hN(self):\n        return 2\n\n\nTABLE_N = (CN._hN,)\n",
        "",
        "CN.run",
    ),
    "a module function named as a method elsewhere": (
        "def _hN():\n    return 1\n\n\ndef fN():\n    return _hN()\n",
        "class DN:\n    def _hN(self):\n        return 2\n\n\nclass EN:\n    def _hN(self):\n        return 3\n\n\n"
        "TABLE_N = (DN._hN, EN._hN)\n",
        "",
        "fN",
    ),
    "a method a test class overrides": (
        "class CN:\n    def run(self):\n        return self._hN()\n\n    def _hN(self):\n        return 1\n",
        "",
        "class TN(CN):\n    def _hN(self):\n        return 2\n",
        None,
    ),
    "a subclass's self in the same module": (
        "class CN:\n    def run(self):\n        return self._hN()\n\n    def _hN(self):\n        return 1\n\n\n"
        "class DN(CN):\n    def gN(self):\n        return self._hN()\n",
        "",
        "",
        None,
    ),
    "a subclass's self the only caller": (
        "class CN:\n    def _hN(self):\n        return 1\n\n\n"
        "class DN(CN):\n    def gN(self):\n        return self._hN()\n",
        "",
        "",
        "DN.gN",
    ),
    "a base written as a class's inner class": (
        "class AN:\n    class CN:\n        def run(self):\n            return self._hN()\n\n"
        "        def _hN(self):\n            return 1\n\n\n"
        "class DN(AN.CN):\n    def _hN(self):\n        return 2\n",
        "",
        "",
        None,
    ),
    # Two classes of one name, each in its own function: two helpers.
    "a same-named class in two functions": (
        "def fN():\n    class HN:\n        def run(self):\n            return self._hN()\n\n"
        "        def _hN(self):\n            return 0\n\n    return HN\n\n\n"
        "def gN():\n    class HN:\n        def run(self):\n            return self._hN()\n\n"
        "        def _hN(self):\n            return 1\n\n    return HN\n",
        "",
        "",
        (("fN.HN._hN", "fN.HN.run"), ("gN.HN._hN", "gN.HN.run")),
    ),
    # A function's class and its subclass there, the base a bare name mypy
    # exports no reference for: one tree, so an override.
    "a function's class and its subclass there": (
        "def fN():\n    class CN:\n        def run(self):\n            return self._hN()\n\n"
        "        def _hN(self):\n            return 1\n\n"
        "    class DN(CN):\n        def _hN(self):\n            return 2\n\n    return DN\n",
        "",
        "",
        None,
    ),
    "a function's class's helper called by self in its subclass there": (
        "def fN():\n    class CN:\n        def run(self):\n            return self._hN()\n\n"
        "        def _hN(self):\n            return 1\n\n"
        "    class DN(CN):\n        def gN(self):\n            return self._hN()\n\n    return DN\n",
        "",
        "",
        None,
    ),
    # An inner class of a function's class: named by its own line.
    "an inner class of a function's class": (
        "def fN():\n    class AN:\n        class CN:\n            def run(self):\n"
        "                return self._hN()\n\n"
        "            def _hN(self):\n                return 1\n\n    return AN\n",
        "",
        "",
        (("fN.AN.CN._hN", "fN.AN.CN.run"),),
    ),
    "a function's subclass of a function's inner class": (
        "def fN():\n    class AN:\n        class CN:\n            def run(self):\n"
        "                return self._hN()\n\n"
        "            def _hN(self):\n                return 1\n\n"
        "    class DN(AN.CN):\n        def _hN(self):\n            return 2\n\n    return DN\n",
        "",
        "",
        None,
    ),
    # The module's own `_hN` beside `from b import _hN as hN`: still used by
    # one function; b's `_hN`, used from a, is not a helper.
    "an aliased import beside the module's own helper": (
        "from b import _hN as hN\n\n\n"
        "def _hN():\n    return 1\n\n\ndef fN():\n    return _hN() + hN()\n",
        "def _hN():\n    return 2\n",
        "",
        "fN",
    ),
    "a test class of another base": (
        "class CN:\n    def run(self):\n        return self._hN()\n\n    def _hN(self):\n        return 1\n",
        "",
        "class TN(RuleBasedStateMachine):\n    def _hN(self):\n        return 2\n",
        "CN.run",
    ),
}


# The shapes the second checker answers otherwise, by design: a receiver
# other than `self` or `cls` (`m._hN`, `DN._hN`) it matches by name, so a
# same-named function or method elsewhere makes it answer "another module".
_BY_NAME = {
    "a module function named as a method elsewhere",
    "a same-named class's same-named method elsewhere",
    "a same-named method of an unrelated class elsewhere",
    "an untyped attribute elsewhere",
}


# Each example is one mypy run (about half a second): fewer examples than
# a pure-Python fuzz, every shape still reached in a run (event counts).
@settings(max_examples=examples(25), deadline=None)
@given(st.lists(st.sampled_from(sorted(_SHAPES)), min_size=1, max_size=8))
def test_the_guard_answers_generated_modules(shapes: list[str]) -> None:
    a: list[str] = []
    b: list[str] = []
    t: list[str] = []
    expected: set[str] = set()
    second: set[str] = set()
    for n, shape in enumerate(shapes):
        event(shape)
        *parts, answer = _SHAPES[shape]
        here, elsewhere, test = (part.replace("N", str(n)) for part in parts)
        a.append(here)
        b.append(elsewhere)
        t.append(test)
        if isinstance(answer, tuple):
            lines = {
                f"a.py {helper} (only caller: {caller})".replace("N", str(n))
                for helper, caller in answer
            }
        elif answer is not None:
            owner = f"C{n}." if answer.startswith(("C", "D")) else ""
            line = f"{owner}_h{n}"
            lines = {
                f"a.py {line} (no caller)"
                if answer == "unused"
                else f"a.py {line} (only caller: {answer.replace('N', str(n))})"
            }
        else:
            lines = set()
        expected |= lines
        if shape not in _BY_NAME:
            second |= lines
    sources = {"a.py": "\n\n".join(a), "b.py": "\n\n".join(b)}
    hooks = {"tests/t.py": "\n\n".join(t)}
    one, unused = violations(sources, hooks)
    found = {re.sub(r":\d+ ", " ", line) for line in (*one, *unused)}
    assert found == expected
    # The second checker, on the same modules: the same answer but where it
    # matches by name (_BY_NAME).
    _, one, unused = classify(sources, hooks)
    found = {re.sub(r":\d+ ", " ", line) for line in (*one, *unused)}
    assert found == second


# --- the closures the write path builds per call -------------------------------

# Each outer on the per-sample or per-batch path, by module and qualified
# name: (the closures built before its first statement that can return, so
# on every call; those it builds in all). A closure is a def or a lambda
# anywhere in the outer, in a loop, a `with`, a `try` or another closure,
# except under an `if`, a `match` or an `except`: a branch (a refusal, a
# rare case) builds it only there. Each costs a function object per call
# (about 55 ns), accepted in ADR 0066 for the outers it lists; one built
# before an early return is paid by the calls that return there too.
_WRITE_PATH = {
    ("gregoreo/ingest/domain/registry.py", "RecordScratchpad.record"): (0, 0),
    # Per sample in a check: the phase change and its window, by method.
    ("gregoreo/facts/domain/checks/check.py", "Check.phase_change"): (0, 0),
    ("gregoreo/facts/domain/checks/series_phase_machine.py", "SeriesPhaseMachine.window"): (0, 0),
    # `_held`, built before the wait's first return.
    ("gregoreo/facts/domain/checks/series_phase_machine.py", "SeriesPhaseMachine._wait"): (1, 1),
    # `_decides`, `_scratchpad` and the decisions' sort key.
    ("gregoreo/ingest/application/deciding.py", "Deciding.decide"): (3, 3),
    ("gregoreo/facts/domain/ha.py", "ScrapingScratchpad.decide"): (0, 0),
    ("gregoreo/ingest/application/store.py", "TimeSeriesStore._dispatch"): (3, 3),
    ("gregoreo/facts/infrastructure/decision_codec.py", "CanonicalOrder.place"): (0, 0),
    ("gregoreo/facts/infrastructure/tenant_log.py", "TenantLog.append_encoded"): (0, 0),
    # Five below its early returns, the build's done callback, and the
    # folded `_step` with its inner `run`.
    ("gregoreo/ingest/infrastructure/compactor.py", "Compactor.maybe_start"): (0, 8),
}


def _closures(function: ast.FunctionDef | ast.AsyncFunctionDef) -> tuple[int, int]:
    def built(node: ast.AST) -> int:
        if isinstance(node, ast.If | ast.Match | ast.ExceptHandler):
            return 0
        own = isinstance(node, (*_FUNCTIONS, ast.Lambda))
        return own + sum(built(child) for child in ast.iter_child_nodes(node))

    every, total, returned = 0, 0, False
    for statement in function.body:
        count = built(statement)
        total += count
        every += 0 if returned else count
        if not isinstance(statement, _FUNCTIONS) and any(
            isinstance(n, ast.Return | ast.Raise) for n in ast.walk(statement)
        ):
            returned = True
    return every, total


def test_the_write_path_builds_only_the_closures_it_lists() -> None:
    root = Path(__file__).resolve().parent.parent
    found = {}
    for path, qualname in _WRITE_PATH:
        tree = ast.parse((root / path).read_text(encoding="utf-8"))
        owner, name = qualname.split(".")
        (cls,) = (n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == owner)
        (function,) = (n for n in cls.body if isinstance(n, _FUNCTIONS) and n.name == name)
        found[path, qualname] = _closures(function)
    assert found == _WRITE_PATH
