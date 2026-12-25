"""PENDING is a phase of a series, and nothing else in gregoreo is called so.

A notification that has not gone out is *owed* (docs/glossary.md). While both were
"pending" a reader had to guess which one a name meant, and a store's `pending` held alerts
though an alert is never PENDING. So every public name of `gregoreo/` that says "pending" is
listed here with what it is about: a new one is the series' phase, or it needs another word.

A name is what other code can say: a class, a function, a parameter, an attribute, a field, a
module's variable, and a string that is an identifier (a key of an answer, a CSS class). Not
judged: private names, a function's own variables, and prose.
"""

import ast
import re

from tests.test_code_style import package

NAMES = {
    # The phase of a series, and the edges into it and out of it.
    "PENDING",
    "Pending",
    "PENDING_ENTERED",
    "PENDING_CANCELLED",
    # A write that the failure a test armed has yet to hit.
    "failure_pending",
}
# The answers' field that says that a PENDING series is no alert.
ANSWERS = "gregoreo/query/application/evidence.py"
# The phase and its edges as the answers and the pages have them.
STRINGS = {"pending", "pending_entered", "pending_cancelled"}


def said(sources: dict[str, str]) -> tuple[dict[str, set[str]], dict[str, set[str]]]:
    """The public names, and the strings that are identifiers, with "pending" in them,
    each with the files that say it."""
    names: dict[str, set[str]] = {}
    strings: dict[str, set[str]] = {}

    def _named(node: ast.AST) -> list[str]:
        match node:
            case ast.ClassDef(name=name) | ast.FunctionDef(name=name):
                return [name]
            case ast.arg(arg=name) | ast.Attribute(attr=name) | ast.keyword(arg=str(name)):
                return [name]
            case _:
                return []

    def _fields(body: list[ast.stmt]) -> list[str]:
        """The variables a module's or a class's body binds."""
        bound = [
            target
            for node in body
            if isinstance(node, ast.Assign | ast.AnnAssign)
            for target in (node.targets if isinstance(node, ast.Assign) else [node.target])
        ]
        return [target.id for target in bound if isinstance(target, ast.Name)]

    def _pending(name: str) -> bool:
        return "pending" in name.lower().split("_") and not name.startswith("_")

    for path, source in sources.items():
        for node in ast.walk(ast.parse(source, path)):
            if isinstance(node, ast.Constant):
                text = node.value if isinstance(node.value, str) else ""
                if re.fullmatch(r"\w+", text) and _pending(text):
                    strings.setdefault(text, set()).add(path)
                continue
            bound = _fields(node.body) if isinstance(node, ast.Module | ast.ClassDef) else []
            for name in filter(_pending, [*_named(node), *bound]):
                names.setdefault(name, set()).add(path)
    return names, strings


def test_pending_names_the_series_phase_alone() -> None:
    names, strings = said(package())
    assert names.pop("pending", set()) == {ANSWERS}
    assert {name: where for name, where in names.items() if name not in NAMES} == {}
    assert {text: where for text, where in strings.items() if text not in STRINGS} == {}
    # What is allowed is there: a name that went is taken off the list.
    assert (set(names), set(strings)) == (NAMES, STRINGS)


def test_a_notification_called_pending_is_found() -> None:
    source = (
        "class Snapshot:\n"
        "    pending: tuple[int, ...]\n"
        "    oldest_pending_lsn = 0\n"
        "    _pending = ()\n"
        "    depending = 1  # another word\n"
        "def count(pending_count):\n"
        "    pending_here = pending_count\n"
        "    return {'pending_total': store.still_pending, 'still pending': pending_here}\n"
    )
    names, strings = said({"a.py": source})
    found = ("pending", "oldest_pending_lsn", "pending_count", "still_pending")
    assert names == {name: {"a.py"} for name in found}
    assert strings == {"pending_total": {"a.py"}}
