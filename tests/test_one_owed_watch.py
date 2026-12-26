"""One `OwedWatch`, with one limit, for every process that says that a delivery is overdue.

The gateway answers `/status` by it, and `query` judges its board by the same rule. Two copies
of it would drift: a limit changed in one of them, and the board says that all is well while
`/status` is a 503. So the watch is part of the facts' shared language, and nothing else
in `gregoreo/` defines a watch or a limit of its own. What the watch does is in
tests/test_owed_watch.py.
"""

import ast
import importlib
import importlib.util

from tests.test_code_style import package

WATCH = "gregoreo.facts.domain.owed_watch"


def test_the_watch_lives_with_the_facts() -> None:
    watch = importlib.import_module(WATCH)
    assert isinstance(watch.OwedWatch, type)
    assert watch.LIMIT_SECONDS == 60
    assert importlib.util.find_spec("gregoreo.gateway.domain.owed_watch") is None


def test_the_gateway_uses_that_watch() -> None:
    gateway = importlib.import_module("gregoreo.gateway.application.ingest_stream")
    assert gateway.OwedWatch is importlib.import_module(WATCH).OwedWatch


def test_one_module_defines_the_watch_and_its_limit() -> None:
    watches: list[str] = []
    limits: list[str] = []
    for path, source in package().items():
        for node in ast.walk(ast.parse(source, path)):
            match node:
                case ast.ClassDef(name="OwedWatch"):
                    watches.append(path)
                case (
                    ast.Assign(targets=[ast.Name(id="LIMIT_SECONDS")])
                    | ast.AnnAssign(target=ast.Name(id="LIMIT_SECONDS"))
                ):
                    limits.append(path)
                case _:
                    pass
    assert watches == ["gregoreo/facts/domain/owed_watch.py"]
    assert limits == ["gregoreo/facts/domain/owed_watch.py"]
