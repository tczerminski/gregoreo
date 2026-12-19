"""The layers point inward: the domain and the application import nothing from
the infrastructure, and the domain nothing from the application.

Why it matters here: the application layer is the reference a reader and the
Rust port take the rules from (docs/adr/0022), and `query` reuses it beside
`ingest`; an application module that opened a file itself would tie the rule
to the disk, and the fold or the chart could no longer be tested from
scripted inputs. The composition roots, gregoreo/ingest/__init__.py and
gregoreo/query/__init__.py (and the entry points beside them: __main__.py,
query/adapters/cli/explain_cli.py), are where the layers meet, and are not
held to it.

Why an AST scan, the same as tests/test_check_purity.py's (whose `imports`
this reuses): it reads every `import` and `from`, inside functions and
under `if TYPE_CHECKING:` too, and needs no dependency (import-linter would
state the rule in config, as a dependency of the tests).

What is enforced, exactly:

- Every module under each directory of `LAYERS`, recursively.
- An import resolves to its absolute name (relative ones against their
  package); then:
  - from the domain: nothing under gregoreo.application,
    gregoreo.ingest.application, gregoreo.query.application,
    gregoreo.infrastructure, gregoreo.facts.infrastructure,
    gregoreo.ingest.infrastructure, gregoreo.ingest.adapters,
    gregoreo.query.infrastructure or gregoreo.query.adapters;
  - from the application: nothing under gregoreo.infrastructure,
    gregoreo.facts.infrastructure, gregoreo.ingest.infrastructure,
    gregoreo.ingest.adapters, gregoreo.query.infrastructure or
    gregoreo.query.adapters;
  - from either: not a facade itself (`import gregoreo`,
    `from gregoreo import x`, `from gregoreo.ingest import x`,
    `from gregoreo.query import x`), which imports the infrastructure, and
    none of the entry points (gregoreo.__main__, gregoreo.explain_cli).
- gregoreo modules outside the layers are followed: what they import is
  held to the importer's rule, so a helper can't carry the infrastructure
  in. Ingest's config is no such helper: it is in ingest/application, a
  layer, so a domain module that imports it is refused.
"""

from pathlib import Path

import pytest

from tests.test_check_purity import imports

ROOT = Path(__file__).resolve().parent.parent
LAYERS = (
    "gregoreo/application",
    "gregoreo/domain",
    "gregoreo/facts/domain",
    "gregoreo/ingest/application",
    "gregoreo/ingest/domain",
    "gregoreo/query/application",
    "gregoreo/query/domain",
)

# What each layer must not reach: a module named so, or under it.
FORBIDDEN = {
    "gregoreo.domain": (
        "gregoreo.application",
        "gregoreo.ingest.application",
        "gregoreo.query.application",
        "gregoreo.infrastructure",
        "gregoreo.facts.infrastructure",
        "gregoreo.ingest.infrastructure",
        "gregoreo.ingest.adapters",
        "gregoreo.query.infrastructure",
        "gregoreo.query.adapters",
        "gregoreo.__main__",
        "gregoreo.explain_cli",
    ),
    "gregoreo.application": (
        "gregoreo.infrastructure",
        "gregoreo.facts.infrastructure",
        "gregoreo.ingest.infrastructure",
        "gregoreo.ingest.adapters",
        "gregoreo.query.infrastructure",
        "gregoreo.query.adapters",
        "gregoreo.__main__",
        "gregoreo.explain_cli",
    ),
    "gregoreo.ingest.application": (
        "gregoreo.infrastructure",
        "gregoreo.facts.infrastructure",
        "gregoreo.ingest.infrastructure",
        "gregoreo.ingest.adapters",
        "gregoreo.query.infrastructure",
        "gregoreo.query.adapters",
        "gregoreo.__main__",
        "gregoreo.explain_cli",
    ),
    "gregoreo.facts.domain": (
        "gregoreo.application",
        "gregoreo.ingest.application",
        "gregoreo.query.application",
        "gregoreo.infrastructure",
        "gregoreo.facts.infrastructure",
        "gregoreo.ingest.infrastructure",
        "gregoreo.ingest.adapters",
        "gregoreo.query.infrastructure",
        "gregoreo.query.adapters",
        "gregoreo.__main__",
        "gregoreo.explain_cli",
    ),
    "gregoreo.ingest.domain": (
        "gregoreo.application",
        "gregoreo.ingest.application",
        "gregoreo.query.application",
        "gregoreo.infrastructure",
        "gregoreo.facts.infrastructure",
        "gregoreo.ingest.infrastructure",
        "gregoreo.ingest.adapters",
        "gregoreo.query.infrastructure",
        "gregoreo.query.adapters",
        "gregoreo.__main__",
        "gregoreo.explain_cli",
    ),
    "gregoreo.query.application": (
        "gregoreo.infrastructure",
        "gregoreo.facts.infrastructure",
        "gregoreo.ingest.infrastructure",
        "gregoreo.ingest.adapters",
        "gregoreo.query.infrastructure",
        "gregoreo.query.adapters",
        "gregoreo.__main__",
        "gregoreo.explain_cli",
    ),
    "gregoreo.query.domain": (
        "gregoreo.application",
        "gregoreo.ingest.application",
        "gregoreo.query.application",
        "gregoreo.infrastructure",
        "gregoreo.facts.infrastructure",
        "gregoreo.ingest.infrastructure",
        "gregoreo.ingest.adapters",
        "gregoreo.query.infrastructure",
        "gregoreo.query.adapters",
        "gregoreo.__main__",
        "gregoreo.explain_cli",
    ),
}
FACADES = ("gregoreo", "gregoreo.ingest", "gregoreo.query")


def _under(name: str, prefix: str) -> bool:
    return name == prefix or name.startswith(prefix + ".")


def _layer_of(module: str) -> str:
    return next(layer for layer in FORBIDDEN if _under(module, layer))


def _breaks(name: str, layer: str) -> bool:
    return name in FACADES or any(_under(name, forbidden) for forbidden in FORBIDDEN[layer])


def violations(root: Path = ROOT) -> list[str]:
    """One line per import that points outward, naming the importer, the module
    imported, and the chain that reached it (for a followed helper)."""
    wrong = []
    for directory in LAYERS:
        for path in sorted((root / directory).rglob("*.py")):
            name = _module_name_in(root, path)
            layer = _layer_of(name)
            todo = [(name, path, (name,))]
            seen = {name}
            while todo:
                importer, source_path, chain = todo.pop()
                source = source_path.read_text(encoding="utf-8")
                is_package = source_path.name == "__init__.py"
                for target in imports(source, importer, is_package):
                    if not _under(target, "gregoreo"):
                        continue
                    if _breaks(target, layer):
                        via = " -> ".join(chain)
                        wrong.append(
                            f"{via}: imports {target!r}, outside the {layer} layer's reach"
                        )
                        continue
                    # A gregoreo module outside the layers: held to the
                    # importer's rule through what it imports.
                    if any(_under(target, layer_name) for layer_name in FORBIDDEN):
                        continue
                    found = _path_in(root, target)
                    if found is not None and target not in seen:
                        seen.add(target)
                        todo.append((target, found, (*chain, target)))
    return wrong


def _module_name_in(root: Path, path: Path) -> str:
    parts = path.relative_to(root).with_suffix("").parts
    return ".".join(parts[:-1] if parts[-1] == "__init__" else parts)


def _path_in(root: Path, module: str) -> Path | None:
    base = root.joinpath(*module.split("."))
    for path in (base.with_suffix(".py"), base / "__init__.py"):
        if path.exists():
            return path
    return None


def test_the_domain_and_the_application_never_import_the_infrastructure():
    wrong = violations()
    assert not wrong, "\n".join(wrong)


def test_every_module_of_both_layers_is_scanned():
    # The scan's own reach: a layer it skipped would pass by being unread.
    names = {
        _module_name_in(ROOT, p) for directory in LAYERS for p in (ROOT / directory).rglob("*.py")
    }
    assert "gregoreo.query.application.live_shard" in names
    assert "gregoreo.query.domain.shard_view" in names
    assert "gregoreo.facts.domain.checks.threshold" in names


# --- the scanner on its own, over fake trees -------------------------------------------


def _tree(tmp_path: Path, files: dict[str, str]) -> Path:
    for relative, source in {
        "gregoreo/__init__.py": "",
        "gregoreo/application/__init__.py": "",
        "gregoreo/domain/__init__.py": "",
        **files,
    }.items():
        path = tmp_path / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(source, encoding="utf-8")
    return tmp_path


@pytest.mark.parametrize(
    ("module", "source", "named"),
    [
        ("application/x.py", "from gregoreo.infrastructure.wal import WalCorrupted\n", "wal"),
        ("application/x.py", "import gregoreo.infrastructure.disk_medium\n", "disk_medium"),
        ("application/x.py", "from ..infrastructure import status\n", "infrastructure"),
        ("application/x.py", "from gregoreo import open_explorer\n", "'gregoreo'"),
        ("application/x.py", "import gregoreo\n", "'gregoreo'"),
        (
            "application/x.py",
            "def f():\n    from gregoreo.infrastructure import wal\n",
            "infrastructure",
        ),
        (
            "application/x.py",
            "from typing import TYPE_CHECKING\n"
            "if TYPE_CHECKING:\n    from gregoreo.infrastructure.medium import Medium\n",
            "medium",
        ),
        ("application/x.py", "from gregoreo.__main__ import main\n", "__main__"),
        ("domain/y.py", "from gregoreo.application.store import TimeSeriesStore\n", "store"),
        ("domain/y.py", "from ..application import facts\n", "application"),
        ("domain/sub/z.py", "from ...infrastructure import wal\n", "infrastructure"),
        ("domain/y.py", "from gregoreo.explain_cli import main\n", "explain_cli"),
    ],
)
def test_an_outward_import_is_refused_naming_importer_and_import(tmp_path, module, source, named):
    root = _tree(tmp_path, {f"gregoreo/{module}": source})
    [line] = violations(root)
    assert line.startswith("gregoreo.")
    assert named in line


def test_a_helper_outside_the_layers_is_followed(tmp_path):
    # gregoreo.config is no layer; what it imports is held to the importer's rule.
    root = _tree(
        tmp_path,
        {
            "gregoreo/config.py": "from gregoreo.infrastructure.wal import WalCorrupted\n",
            "gregoreo/application/x.py": "from gregoreo.config import Config\n",
        },
    )
    [line] = violations(root)
    assert line.startswith("gregoreo.application.x -> gregoreo.config: ")


@pytest.mark.parametrize(
    ("module", "source"),
    [
        ("application/x.py", "from gregoreo.domain.audit import AuditEntry\n"),
        ("application/x.py", "from gregoreo.application.chart import Selector\n"),
        ("application/x.py", "from .chart import Selector\n"),
        ("application/x.py", "from gregoreo.config import Config\n"),
        ("application/x.py", "import json\nimport threading\n"),
        ("domain/y.py", "from gregoreo.domain.labels import Labels\n"),
        ("domain/y.py", "from . import labels\n"),
        # A comment or a string naming the infrastructure is no import.
        ("application/x.py", "# infrastructure/status.py\nX = 'gregoreo.infrastructure'\n"),
    ],
)
def test_an_inward_import_is_accepted(tmp_path, module, source):
    root = _tree(tmp_path, {f"gregoreo/{module}": source})
    assert violations(root) == []


def test_the_failure_names_every_violation(tmp_path):
    root = _tree(
        tmp_path,
        {
            "gregoreo/application/a.py": "from gregoreo.infrastructure import wal\n",
            "gregoreo/domain/b.py": "from gregoreo.application import facts\n",
        },
    )
    lines = violations(root)
    assert len(lines) == 2
    assert any("gregoreo.application.a" in line for line in lines)
    assert any("gregoreo.domain.b" in line for line in lines)
