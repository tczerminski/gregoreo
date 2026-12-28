"""The per-process layout, held as fourteen rules over the imports and the files.

gregoreo is one directory per process (docs/adr/0065): `facts/`, the shared
language, every process imports and that imports none of them; the
processes `ingest`, `query`, `compact`, `deliver` and `gateway`; the
read-only tool `verify/`; the tool `define/`, a client of the ingest port; the launcher `__main__.py`, the one module that wires several
processes; and `__init__.py`, which imports nothing, so importing one
process never loads another (the compaction child imports `ingest`'s
modules by name and would otherwise load `query` too).

The rules cover the Python reference (`gregoreo/`) only. The Rust
implementation is bound by correctness against this one (the same facts and
decisions, by differential tests) and by performance, and by nothing else
(ADR 0065).

Why an AST scan, as tests/test_check_purity.py's (whose `imports` and
`followed` this reuses): it reads every `import` and `from`, inside
functions and under `if TYPE_CHECKING:` too, with relative ones resolved,
and needs no dependency (import-linter would state the rules in config, as
a dependency of the tests). This module is the checker: `violations()`
returns one line per broken rule, naming the module, the import (or the
call, the file) and the rule.

`P` is a process (`ingest`, `query`, `compact`, `deliver`, `gateway`); `X` is
`facts` or a `P`. What an import names: the module after `import`, the module
after `from`, and `X.Y` of `from X import Y` when `X.Y` is a module of
the tree (so `from gregoreo.ingest import infrastructure` is an import of
`gregoreo.ingest.infrastructure`).

1. Every module lives in `facts/`, a `P/`, `verify/` or `define/`, or is
   `__init__.py` or `__main__.py`; no other directory is directly under
   `gregoreo/`. `__pycache__` is ignored, except a directory that holds
   only `__pycache__` (the ghost of a deleted package, which still imports
   as an empty namespace package), refused wherever it is.
2. `gregoreo/__init__.py` imports nothing from gregoreo; nothing imports
   `gregoreo.__main__`; nothing but `__main__.py` (and `verify/` itself)
   imports `gregoreo.verify`, and so for `gregoreo.define`. "Only `__main__.py` and `verify/` import
   more than one process" is not checked a second time: rule 1 puts every
   other module in a package, and rule 3 holds each package to itself.
3. `P/` imports from gregoreo only `gregoreo.facts…` and `gregoreo.P…`;
   `facts/` only `gregoreo.facts…`; `verify/` only `gregoreo.facts…`,
   `gregoreo.ingest…`, `gregoreo.compact…` and `gregoreo.verify…`;
   `define/` only `gregoreo.facts…` and `gregoreo.define…`: a client knows what the
   pages of the port and of the audit say, and nothing of `ingest`.
4. `X/domain/` imports only the standard library
   (`sys.stdlib_module_names`), `gregoreo.facts.domain…` and
   `gregoreo.X.domain…`. Any standard module, `socket` and `time` too:
   weaker than "no I/O, no clock"; tests/test_check_purity.py keeps that
   stricter rule for the checks.
5. `X/application/` imports from gregoreo only `gregoreo.facts.domain…`,
   `gregoreo.X.domain…` and `gregoreo.X.application…`: an allow-list, so
   no infrastructure, no adapter, and no module beside the layers either,
   neither a facade (`gregoreo` or `gregoreo.<package>`, the package
   roots, which wire the infrastructure: `gregoreo.ingest` imports
   `log_writer`) nor a module directly under `P/` (`deliver/compose.py`).
6. Outside `P/adapters/`, only the composition roots (`COMPOSITION_ROOTS`)
   import `gregoreo.P.adapters…`: the core never imports its adapters.
7. An adapter, `P/adapters/<name>/`, imports no other adapter
   (`gregoreo.P.adapters.<other>`).
8. Outside `adapters/`, every import outside gregoreo is the standard
   library, lazy or not; inside an adapter, another one is allowed only
   inside a function (lazy), so the core and the launcher load without it.
9. The single writer. Outside `gregoreo/ingest/` and `__main__.py` (which
   wires the `ingest` role), every call of `DiskMedium` (an `ast.Call` whose
   callee's name is it, so a docstring is not one) passes `read_only=True`,
   and a log is opened as a `LogReader`, which has no method that writes:
   no import of the log that writes or of a part of it (`LOG_WRITER`,
   `LOG_WRITER_PARTS`), nor of the package root `gregoreo.ingest`, which
   holds that log and its openers; no import of `LogWriter` or of an opener
   (`LOG_OPENERS`) from any module, under whatever name; no call of either,
   and no attribute of either name, called or not, nor one that spells the
   module of that log or of a part of it, whatever comes after it
   (`import gregoreo.ingest.application` makes them all reachable). What
   lies below the root (`gregoreo.ingest.application`) may be imported.
   `verify`, which rule 3 lets import `ingest`, is held by this rule alone:
   no module is exempt.

   The classes of the log's files are in `facts/`, for every process to
   import, so their use is held too: no attribute that hands a reader's open
   files over (`HAND_OVERS`), called or not; `OpenLog` and `WriteAheadLog`
   (`FILE_OPENERS`) named, but in an import, only in the one module of
   `facts/` that needs each; `DiskMedium` named, but in an import, only to
   call it. So an annotation names `Medium`, not `DiskMedium`.
   `ALLOWED_WRITERS` names the modules that implement the writable mode, for
   a medium alone; an entry whose module defines no `read_only` parameter is
   stale, and refused.

   Known limits, as the rule goes by names. Not seen: a class of `facts/`
   imported under another name (`from … import DiskMedium as DM; DM(path)`);
   an alias of a package on the way to the log's module (`import
   gregoreo.ingest.infrastructure as i; i.log_writer`); a name in a string
   or put together at run time (`getattr(reader, "take_over")`,
   `importlib.import_module`); a class taken from an object
   (`type(medium)(path)`); a private member that holds the open files
   (`reader._log`); a file of the log opened without these classes
   (`open(path, "ab")`, `FileOps`).
10. Each package present (`facts`, `verify`, `define`, each process that exists) has
    a `README.md` and a `docs/` holding a `.md`. Besides `docs/`, the
    query's `static/` and `__pycache__` (and what they hold), every
    directory under `gregoreo/` is a Python package (has `__init__.py`).
11. A term is defined only at the root: no paragraph of a Markdown file
    under `gregoreo/` opens with a headword of `docs/glossary.md`. A
    headword is the whole bold run that opens a glossary paragraph,
    compared whole (`**Evidence.**` is not `**Evidence (the evidence
    contract).**`), with its whitespace collapsed, since either side may
    wrap it. Every Markdown file under `gregoreo/` is read (today only the
    READMEs and `docs/`).
12. `ingest` does not know `.col`: no module under `gregoreo/ingest/`
    reaches `column_codec` or `compacted`, directly or through other
    gregoreo modules (the transitive graph of imports). A path through a
    `COL_ALLOWED` module is not reported; an entry whose module no longer
    imports either is stale, and refused. The walk also enters the
    `__init__` of every ancestor package of each module it visits, since
    Python runs them on import.
13. `ingest`, `deliver` and the gateway have one thread each: no module under
    `gregoreo/ingest/`, `gregoreo/deliver/` or `gregoreo/gateway/` (`ONE_THREAD`) imports `threading`, `queue`, `concurrent.futures`, `multiprocessing` or
    `asyncio` (`THREADED`), and none calls `to_thread` or
    `run_in_executor`. Only `STOP_FLAG` imports `threading`, for the event its signal
    handler sets. A thread a library starts by itself is not seen
    here; tests/test_one_thread.py counts those of the running process.
14. The ingest port is the only way into `ingest`: no module under
    `gregoreo/ingest/` imports `http`, `urllib` or `socketserver`
    (`HTTP`). A socket it opens by hand is not seen here;
    tests/test_port_process.py reads those of the running process.

A directory is reported once, for the first of rules 1 and 10 it breaks
(a ghost is no package either); an import, once for each rule it breaks.
"""

import ast
import re
import sys
import tempfile
from pathlib import Path

import pytest

from tests.test_check_purity import ESCAPES, followed, imports

ROOT = Path(__file__).resolve().parent.parent
PROCESSES = ("ingest", "query", "compact", "deliver", "gateway")
TOOLS = ("verify", "define")
PACKAGES = ("facts", *PROCESSES, *TOOLS)
# What each package may import from gregoreo (rule 3).
REACH = {
    "facts": ("facts",),
    **{process: ("facts", process) for process in PROCESSES},
    "verify": ("facts", "ingest", "compact", "verify"),
    "define": ("facts", "define"),
}
STATIC = "gregoreo/query/adapters/http/static"

RULES = {
    1: "every module lives in facts/, a process, a tool, __init__.py or __main__.py",
    2: "the root imports nothing, nothing imports the launcher, only it imports a tool",
    3: "a package imports only facts and itself (verify also ingest and compact)",
    4: "a domain imports only the standard library, facts' domain and its own",
    5: "an application imports only the domains and its own application",
    6: "only a composition root imports a process's adapters",
    7: "an adapter imports no other adapter",
    8: "only the standard library, or another module lazily in an adapter",
    9: "outside ingest, a medium opens with read_only=True and a log as a LogReader",
    10: "each package has a README.md and docs/, every other directory is a package",
    11: "a term is defined only in the root glossary",
    12: "ingest does not know the .col format",
    13: "ingest, deliver and the gateway have one thread each",
    14: "ingest speaks no HTTP",
}

# The modules that wire adapters into their process.
COMPOSITION_ROOTS = {
    "gregoreo.__main__": "ADR 0065: the launcher wires every role",
    # Created by the deliver role; named before it exists.
    "gregoreo.deliver.compose": "ADR 0065: deliver's wiring, which the launcher calls",
    "gregoreo.gateway.compose": "ADR 0065: the gateway's wiring, which the launcher calls",
}
# The modules outside ingest/ that implement a writable mode.
_SHARED = (
    "ADR 0065: every process shares the medium, and its flag also decides the directory's lock"
)
ALLOWED_WRITERS = {
    "gregoreo/facts/infrastructure/wal.py": _SHARED,
    "gregoreo/facts/infrastructure/disk_medium.py": _SHARED,
}
# The module of the log that writes, which nothing outside ingest/ and the launcher
# imports, and the functions of ingest/ that open one over a medium.
LOG_WRITER = "gregoreo.ingest.infrastructure.log_writer"
# Its parts, which it is made of and which don't know it: held as it is.
LOG_WRITER_PARTS = (
    "gregoreo.ingest.infrastructure.compaction",
    "gregoreo.ingest.infrastructure.catalog_writer",
)
LOG_OPENERS = ("open_store", "open_memory_store")
# What gives a reader's open files away, to append to, cut and delete.
HAND_OVERS = ("take_over", "take_begun")
# The classes of facts/ that open a log's files for writing unless told, each with
# the one module outside ingest/ that uses it.
FILE_OPENERS = {
    "OpenLog": "gregoreo.facts.infrastructure.log_reader",
    "WriteAheadLog": "gregoreo.facts.infrastructure.disk_medium",
}
COL = ("gregoreo.facts.infrastructure.column_codec", "gregoreo.facts.infrastructure.compacted")
# The modules a path from ingest to COL may go through.
COL_ALLOWED = {
    "gregoreo/ingest/infrastructure/log_writer.py": (
        "ADR 0065: the log skims a .col before retention deletes it, and compacts no segment"
        " longer than a .col may span"
    ),
    "gregoreo/ingest/infrastructure/compaction.py": (
        "ADR 0065: ingest writes the .col files until compact is its own process"
    ),
    "gregoreo/facts/infrastructure/log_reader.py": (
        "ADR 0065: ingest's start reads its .col files until compact is its own process"
    ),
    "gregoreo/facts/infrastructure/segments.py": (
        "ADR 0065: ingest reads the segments it keeps as .col until compact is its own process"
    ),
    "gregoreo/ingest/infrastructure/compactor.py": (
        "ADR 0065: compaction is scheduled inside ingest until compact is its own process"
    ),
    "gregoreo/ingest/infrastructure/build_child.py": (
        "ADR 0065: ingest starts the child that builds a .col until compact is its own process"
    ),
}

# The processes of one thread (rule 13).
ONE_THREAD = ("ingest", "deliver", "gateway")
# The one import of threads in them: a `threading.Event`, which a signal sets and the loop
# waits on between two polls.
STOP_FLAG = ("gregoreo.deliver.compose", "threading")
# What starts a thread or a pool, or is of use only between threads.
THREADED = ("threading", "queue", "concurrent", "multiprocessing", "asyncio")
# What serves or asks over HTTP (rule 14).
HTTP = ("http", "urllib", "socketserver")


def violations(root: Path = ROOT) -> list[str]:
    """One line per broken rule, naming the module (or file), what breaks it and the rule."""
    modules = _modules(root)
    sources = {name: path.read_text(encoding="utf-8") for name, path in modules.items()}

    def targets_of(name: str, *, is_package: bool) -> list[str]:
        """What a module imports: every module named, and X.Y of `from X import Y` if a module.

        `imports` also names the builtins that load code (`eval`, `open`): no
        import here; tests/test_check_purity.py holds them for the checks.
        """
        source = sources[name]
        named = [
            target
            for target in imports(source, name, is_package=is_package)
            if target not in ESCAPES
        ]
        submodules = [
            target for target in followed(source, name, is_package=is_package) if target in modules
        ]
        return list(dict.fromkeys([*named, *submodules]))

    targets = {
        name: targets_of(name, is_package=path.name == "__init__.py")
        for name, path in modules.items()
    }
    return [
        *_files(root),
        *(line for name in modules for line in _imports(name, targets[name], sources[name])),
        *_writers(sources, targets),
        *_glossary(root),
        *_col(modules, targets),
        *_threads(sources),
        *_http(sources),
    ]


def _line(subject: str, what: str, rule: int) -> str:
    return f"{subject}: {what} (rule {rule}: {RULES[rule]})"


def _under(name: str, prefix: str) -> bool:
    return name == prefix or name.startswith(prefix + ".")


def _stdlib(name: str) -> bool:
    return name.split(".")[0] in sys.stdlib_module_names


def _name(relative: Path) -> str:
    parts = relative.with_suffix("").parts
    return ".".join(parts[:-1] if parts[-1] == "__init__" else parts)


def _modules(root: Path) -> dict[str, Path]:
    """Every module under gregoreo/, by its dotted name, in order."""
    found = sorted((root / "gregoreo").rglob("*.py"))
    return {_name(path.relative_to(root)): path for path in found}


def _files(root: Path) -> list[str]:
    """Rules 1 and 10 on the files and directories."""
    top = root / "gregoreo"
    wrong = [
        _line(_name(path.relative_to(root)), "outside every package", 1)
        for path in sorted(top.glob("*.py"))
        if path.name not in ("__init__.py", "__main__.py")
    ]
    for directory in sorted(path for path in top.rglob("*") if path.is_dir()):
        relative = directory.relative_to(root)
        where = relative.as_posix()
        # docs/ is exempt only inside a package: gregoreo/docs/ is held by rule 1.
        if (
            "__pycache__" in relative.parts
            or "docs" in relative.parts[2:]
            or relative.is_relative_to(STATIC)
        ):
            continue
        if [child.name for child in directory.iterdir()] == ["__pycache__"]:
            wrong.append(_line(where, "holds only __pycache__", 1))
        elif len(relative.parts) == 2 and relative.name not in PACKAGES:
            wrong.append(_line(where, "no package of the layout", 1))
        elif not (directory / "__init__.py").exists():
            wrong.append(_line(where, "not a Python package", 10))
    for package in PACKAGES:
        if (top / package).is_dir():
            if not (top / package / "README.md").exists():
                wrong.append(_line(f"gregoreo/{package}", "no README.md", 10))
            if not list((top / package / "docs").glob("*.md")):
                wrong.append(_line(f"gregoreo/{package}/docs", "holds no .md", 10))
    return wrong


def _imports(name: str, targets: list[str], source: str) -> list[str]:
    """Rules 2 to 8, for each import of module `name`, in the rules' order."""
    parts = name.split(".")
    package = parts[1] if len(parts) > 1 else ""
    layer = parts[2] if len(parts) > 2 and package in ("facts", *PROCESSES) else ""
    # The absolute imports outside every function body (rule 8's eager ones).
    tree = ast.parse(source)
    lazy = {
        id(node)
        for function in ast.walk(tree)
        if isinstance(function, ast.FunctionDef | ast.AsyncFunctionDef)
        for node in ast.walk(function)
    }
    eager = set()
    for node in ast.walk(tree):
        match node:
            case ast.Import(names=names) if id(node) not in lazy:
                eager |= {alias.name for alias in names}
            case ast.ImportFrom(module=str(module), level=0) if id(node) not in lazy:
                eager.add(module)
    wrong = []
    for target in targets:
        aimed = target.split(".")
        ours = aimed[0] == "gregoreo"
        broken = {
            2: (name == "gregoreo" and ours)
            or _under(target, "gregoreo.__main__")
            or any(
                _under(target, f"gregoreo.{tool}")
                and name != "gregoreo.__main__"
                and not _under(name, f"gregoreo.{tool}")
                for tool in TOOLS
            ),
            3: package in REACH
            and ours
            and not any(_under(target, f"gregoreo.{other}") for other in REACH[package]),
            4: layer == "domain"
            and not (
                _stdlib(target)
                or _under(target, "gregoreo.facts.domain")
                or _under(target, f"gregoreo.{package}.domain")
            ),
            5: layer == "application"
            and ours
            and not (
                _under(target, "gregoreo.facts.domain")
                or _under(target, f"gregoreo.{package}.domain")
                or _under(target, f"gregoreo.{package}.application")
            ),
            6: ours
            and len(aimed) > 2
            and aimed[1] in PROCESSES
            and aimed[2] == "adapters"
            and not _under(name, ".".join(aimed[:3]))
            and name not in COMPOSITION_ROOTS,
            7: layer == "adapters"
            and len(parts) > 3
            and aimed[:3] == parts[:3]
            and len(aimed) > 3
            and aimed[3] != parts[3],
            8: not ours and not _stdlib(target) and (layer != "adapters" or target in eager),
        }
        wrong += [
            _line(name, f"imports {target!r}", rule)
            for rule, is_broken in broken.items()
            if is_broken
        ]
    return wrong


def _writers(sources: dict[str, str], targets: dict[str, list[str]]) -> list[str]:
    """Rule 9: outside ingest, a `DiskMedium` is opened read-only and a log as a `LogReader`."""

    def passes_true(call: ast.Call, name: str) -> bool:
        return any(
            keyword.arg == name
            and isinstance(keyword.value, ast.Constant)
            and keyword.value.value is True
            for keyword in call.keywords
        )

    allowed = {_name(Path(path)) for path in ALLOWED_WRITERS}
    wrong = []
    for name, source in sources.items():
        if _under(name, "gregoreo.ingest") or name == "gregoreo.__main__":
            continue
        wrong += [
            _line(name, f"imports {target!r}, the log that writes", 9)
            for target in targets[name]
            if any(_under(target, module) for module in (LOG_WRITER, *LOG_WRITER_PARTS))
        ]
        if "gregoreo.ingest" in targets[name]:
            what = "imports the root of ingest, which opens a log that writes"
            wrong.append(_line(name, what, 9))
        nodes = list(ast.walk(ast.parse(source)))
        called = {id(node.func) for node in nodes if isinstance(node, ast.Call)}
        for node in nodes:
            match node:
                case ast.ImportFrom(names=names):
                    wrong += [
                        _line(name, f"imports {alias.name} on line {node.lineno}", 9)
                        for alias in names
                        if alias.name in ("LogWriter", *LOG_OPENERS)
                    ]
                case ast.Attribute(attr=attribute) if (
                    attribute in ("LogWriter", *LOG_OPENERS) and id(node) not in called
                ):
                    wrong.append(_line(name, f"names {attribute} on line {node.lineno}", 9))
                case ast.Attribute(attr=named) if named in HAND_OVERS:
                    wrong.append(_line(name, f"names {named} on line {node.lineno}", 9))
                case ast.Name(id=named) | ast.Attribute(attr=named) if FILE_OPENERS.get(
                    named, name
                ) != name or (
                    named == "DiskMedium" and name not in allowed and id(node) not in called
                ):
                    wrong.append(_line(name, f"names {named} on line {node.lineno}", 9))
                case ast.Attribute() if (spelled := ast.unparse(node)) in (
                    LOG_WRITER,
                    *LOG_WRITER_PARTS,
                ):
                    wrong.append(_line(name, f"names {spelled} on line {node.lineno}", 9))
                case ast.Call(func=ast.Name(id=callee) | ast.Attribute(attr=callee)) if (
                    callee == "DiskMedium"
                    and name not in allowed
                    and not passes_true(node, "read_only")
                ):
                    what = f"calls DiskMedium without read_only=True on line {node.lineno}"
                    wrong.append(_line(name, what, 9))
                case ast.Call(func=ast.Name(id=callee) | ast.Attribute(attr=callee)) if (
                    callee == "LogWriter"
                ):
                    what = f"opens a LogWriter, not a LogReader, on line {node.lineno}"
                    wrong.append(_line(name, what, 9))
                case ast.Call(func=ast.Name(id=callee) | ast.Attribute(attr=callee)) if (
                    callee in LOG_OPENERS
                ):
                    what = f"calls {callee}, which opens a log that writes, on line {node.lineno}"
                    wrong.append(_line(name, what, 9))
    for path, reason in ALLOWED_WRITERS.items():
        tree = ast.parse(sources.get(_name(Path(path)), ""))
        if not any(
            argument.arg == "read_only"
            for node in ast.walk(tree)
            if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)
            for argument in (*node.args.posonlyargs, *node.args.args, *node.args.kwonlyargs)
        ):
            what = f"a stale exception, it defines no read_only parameter ({reason})"
            wrong.append(_line(path, what, 9))
    return wrong


def _glossary(root: Path) -> list[str]:
    """Rule 11: no paragraph of a package's Markdown opens with a glossary headword."""

    def opening_bold_runs(text: str) -> list[str]:
        """The bold run that opens each paragraph, its whitespace collapsed."""
        found = re.findall(r"(?:\A|\n[ \t]*\n)(\*\*.+?\*\*)", text, re.DOTALL)
        return [" ".join(run.split()) for run in found]

    headwords = set(opening_bold_runs((root / "docs" / "glossary.md").read_text(encoding="utf-8")))
    wrong = []
    for path in sorted((root / "gregoreo").rglob("*.md")):
        for run in opening_bold_runs(path.read_text(encoding="utf-8")):
            if run in headwords:
                what = f"opens a paragraph with the glossary's headword {run!r}"
                wrong.append(_line(path.relative_to(root).as_posix(), what, 11))
    return wrong


def _col(modules: dict[str, Path], targets: dict[str, list[str]]) -> list[str]:
    """Rule 12: no module under ingest/ reaches a .col module, but through COL_ALLOWED."""
    allowed = {_name(Path(path)) for path in COL_ALLOWED}
    wrong = []
    for start in (name for name in modules if _under(name, "gregoreo.ingest")):
        if start in allowed:
            continue
        chains: dict[str, tuple[str, ...]] = {start: (start,)}
        todo = [start]
        while todo:
            here = todo.pop(0)
            parts = here.split(".")
            ancestors = [".".join(parts[:i]) for i in range(1, len(parts))]
            for there in [*targets[here], *ancestors]:
                if there not in modules or there in chains or there in allowed:
                    continue
                chains[there] = (*chains[here], there)
                if there in COL:
                    what = f"reaches {there!r} through {' -> '.join(chains[there])}"
                    wrong.append(_line(start, what, 12))
                else:
                    todo.append(there)
    for path, reason in COL_ALLOWED.items():
        if not set(COL) & set(targets.get(_name(Path(path)), ())):
            what = f"a stale exception, it imports no .col module ({reason})"
            wrong.append(_line(path, what, 12))
    return wrong


def _threads(sources: dict[str, str]) -> list[str]:
    """Rule 13: a process of one thread imports no module of threads, and hands no work to one."""
    wrong = []
    for name, source in sources.items():
        if not any(_under(name, f"gregoreo.{process}") for process in ONE_THREAD):
            continue
        wrong += [
            _line(name, f"imports {target!r}", 13)
            for target in imports(source, name)
            if target.split(".")[0] in THREADED and (name, target) != STOP_FLAG
        ]
        for node in ast.walk(ast.parse(source)):
            match node:
                case ast.Call(func=ast.Name(id=callee) | ast.Attribute(attr=callee)) if callee in (
                    "to_thread",
                    "run_in_executor",
                ):
                    wrong.append(_line(name, f"calls {callee} on line {node.lineno}", 13))
    return wrong


def _http(sources: dict[str, str]) -> list[str]:
    """Rule 14: `ingest` imports no module of HTTP."""
    return [
        _line(name, f"imports {target!r}", 14)
        for name, source in sources.items()
        if _under(name, "gregoreo.ingest")
        for target in imports(source, name)
        if target.split(".")[0] in HTTP
    ]


# --- the package -----------------------------------------------------------------


def test_the_package_keeps_every_rule() -> None:
    wrong = violations()
    assert wrong == [], "\n".join(wrong)


def test_every_module_of_the_package_is_scanned() -> None:
    # The scan's own reach: a package it skipped would pass by being unread.
    names = set(_modules(ROOT))
    assert {
        "gregoreo",
        "gregoreo.__main__",
        "gregoreo.define.in_force",
        "gregoreo.define.source",
        "gregoreo.facts.domain.checks.check",
        "gregoreo.facts.domain.checks.series_phase_machine",
        "gregoreo.gateway.adapters.http.http_gateway",
        "gregoreo.gateway.application.ingest_stream",
        "gregoreo.gateway.compose",
        "gregoreo.ingest.adapters.port.port_server",
        "gregoreo.ingest.adapters.port.serving",
        "gregoreo.query.application.live_shard",
        "gregoreo.query.domain.shard_view",
        "gregoreo.verify",
        LOG_WRITER,
        *LOG_WRITER_PARTS,
    } <= names
    # Named by hand in rule 9: one renamed would leave the rule holding nothing.
    ingest = ast.parse((ROOT / "gregoreo/ingest/__init__.py").read_text(encoding="utf-8"))
    assert set(LOG_OPENERS) <= {n.name for n in ingest.body if isinstance(n, ast.FunctionDef)}
    defined = {
        node.name
        for path in (ROOT / "gregoreo/facts/infrastructure").glob("*.py")
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8")))
        if isinstance(node, ast.ClassDef | ast.FunctionDef)
    }
    assert {"DiskMedium", *HAND_OVERS, *FILE_OPENERS} <= defined
    assert set(FILE_OPENERS.values()) <= names


@pytest.mark.parametrize(
    "module", ["gregoreo.ingest.application.stream", "gregoreo.ingest.adapters.port.port_server"]
)
def test_the_port_carries_a_bundle_without_knowing_what_it_is_about(module: str) -> None:
    """A stream gives a bundle to the store and its answer back. What a check is, or any later
    kind of entity, is the business of the lifecycles behind the store: a kind that is added
    changes neither of these two."""
    tree = ast.parse(_modules(ROOT)[module].read_text(encoding="utf-8"))
    # Of the package's own modules and of what is taken from a bundle.
    imported = {
        (node.module, alias.name)
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module
        for alias in node.names
    }
    assert [one for one in imported if ".checks" in one[0] or one[1].startswith("Check")] == []
    attributes = {node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute)}
    assert not attributes & {"FactKind", "content", "replaces", "read_up_to"}


def test_every_exception_names_its_adr() -> None:
    reasons = [
        *COMPOSITION_ROOTS.values(),
        *ALLOWED_WRITERS.values(),
        *COL_ALLOWED.values(),
    ]
    assert all(reason.startswith("ADR 0065: ") for reason in reasons)


# --- the checker on its own, over synthetic trees --------------------------------

# A module that implements a writable mode, as ALLOWED_WRITERS needs.
WRITABLE = "def open_it(path, read_only=False):\n    return path\n"
CLEAN = {
    # A headword wrapped over two lines, as the glossary wraps long ones.
    "docs/glossary.md": "# Glossary\n\n**Evidence (the evidence\ncontract).** What it rests on.\n",
    "gregoreo/__init__.py": '"""The package root."""\n',
    "gregoreo/__main__.py": "",
    "gregoreo/query/__init__.py": "",
    "gregoreo/compact/__init__.py": "",
    "gregoreo/define/__init__.py": "",
    "gregoreo/verify/__init__.py": "log = LogReader(medium, full_read=True)\n",
    "gregoreo/ingest/infrastructure/log_writer.py": (
        "from gregoreo.facts.infrastructure.compacted import Built\n"
    ),
    "gregoreo/ingest/infrastructure/compaction.py": (
        "from gregoreo.facts.infrastructure.compacted import Built\n"
    ),
    "gregoreo/facts/infrastructure/log_reader.py": (
        "from gregoreo.facts.infrastructure.compacted import Built\n"
    ),
    "gregoreo/facts/infrastructure/segments.py": (
        "from gregoreo.facts.infrastructure.compacted import Built\n"
    ),
    "gregoreo/facts/infrastructure/wal.py": WRITABLE,
    "gregoreo/facts/infrastructure/disk_medium.py": WRITABLE,
    "gregoreo/facts/infrastructure/compacted.py": "",
    "gregoreo/facts/infrastructure/column_codec.py": "",
    "gregoreo/ingest/infrastructure/compactor.py": (
        "from gregoreo.facts.infrastructure.compacted import Built, build_from_path\n"
    ),
    "gregoreo/ingest/infrastructure/build_child.py": (
        "from gregoreo.facts.infrastructure.compacted import Built, build_from_path\n"
    ),
    **{f"gregoreo/{package}/README.md": f"# {package}\n" for package in PACKAGES},
    **{f"gregoreo/{package}/docs/notes.md": "Notes.\n" for package in PACKAGES},
}
for absent in ("deliver", "gateway"):
    del CLEAN[f"gregoreo/{absent}/README.md"], CLEAN[f"gregoreo/{absent}/docs/notes.md"]


def _tree(tmp_path: Path, files: dict[str, str]) -> Path:
    """A layout that keeps every rule, with `files` written over it.

    Every directory a `.py` file is written in becomes a package (an empty
    `__init__.py` unless one is given), so a test names only what it is about.
    Each call builds a fresh tree, so a test may build several.
    """
    root = Path(tempfile.mkdtemp(dir=tmp_path))
    for relative, text in {**CLEAN, **files}.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        if path.suffix == ".py":
            for package in Path(relative).parents[:-1]:
                init = root / package / "__init__.py"
                if not init.exists():
                    init.write_text("", encoding="utf-8")
    return root


def _lines(tmp_path: Path, files: dict[str, str]) -> list[str]:
    return violations(_tree(tmp_path, files))


def _import(importer: str, target: str, rule: int) -> str:
    return f"{importer}: imports {target!r} (rule {rule}: {RULES[rule]})"


def test_the_synthetic_layout_keeps_every_rule(tmp_path: Path) -> None:
    assert _lines(tmp_path, {}) == []


# Rule 1.


def test_a_module_outside_every_package_is_refused(tmp_path: Path) -> None:
    assert _lines(tmp_path, {"gregoreo/config.py": ""}) == [
        f"gregoreo.config: outside every package (rule 1: {RULES[1]})"
    ]


def test_a_directory_outside_the_layout_is_refused(tmp_path: Path) -> None:
    assert _lines(tmp_path, {"gregoreo/domain/labels.py": ""}) == [
        f"gregoreo/domain: no package of the layout (rule 1: {RULES[1]})"
    ]


def test_a_docs_directory_outside_a_package_is_refused(tmp_path: Path) -> None:
    # docs/ is exempt from rule 10 only inside a package.
    assert _lines(tmp_path, {"gregoreo/docs/x.py": ""}) == [
        f"gregoreo/docs: no package of the layout (rule 1: {RULES[1]})"
    ]


@pytest.mark.parametrize("ghost", ["gregoreo/domain", "gregoreo/query/old"])
def test_a_directory_holding_only_pycache_is_refused(tmp_path: Path, ghost: str) -> None:
    lines = _lines(tmp_path, {f"{ghost}/__pycache__/labels.cpython-314.pyc": ""})
    assert lines == [f"{ghost}: holds only __pycache__ (rule 1: {RULES[1]})"]


def test_a_pycache_beside_modules_is_ignored(tmp_path: Path) -> None:
    assert _lines(tmp_path, {"gregoreo/query/__pycache__/x.cpython-314.pyc": ""}) == []


# Rule 2.


def test_the_package_root_imports_nothing_from_gregoreo(tmp_path: Path) -> None:
    assert _lines(tmp_path, {"gregoreo/__init__.py": "from gregoreo import facts\n"}) == [
        _import("gregoreo", "gregoreo", 2),
        _import("gregoreo", "gregoreo.facts", 2),
    ]
    assert _lines(tmp_path, {"gregoreo/__init__.py": "import json\n"}) == []


def test_nothing_imports_the_launcher(tmp_path: Path) -> None:
    lines = _lines(tmp_path, {"gregoreo/verify/x.py": "from gregoreo.__main__ import main\n"})
    assert lines == [
        _import("gregoreo.verify.x", "gregoreo.__main__", 2),
        _import("gregoreo.verify.x", "gregoreo.__main__", 3),
    ]


@pytest.mark.parametrize("tool", TOOLS)
def test_only_the_launcher_imports_a_tool(tmp_path: Path, tool: str) -> None:
    lines = _lines(tmp_path, {"gregoreo/query/x.py": f"import gregoreo.{tool}\n"})
    assert lines == [
        _import("gregoreo.query.x", f"gregoreo.{tool}", 2),
        _import("gregoreo.query.x", f"gregoreo.{tool}", 3),
    ]
    files = {
        "gregoreo/__main__.py": f"import gregoreo.{tool}\n",
        f"gregoreo/{tool}/x.py": f"from gregoreo.{tool} import y\n",
    }
    assert _lines(tmp_path, files) == []


# Rule 3.


def test_a_process_imports_only_facts_and_itself(tmp_path: Path) -> None:
    # In infrastructure, which rule 5 does not hold, so only rule 3 speaks.
    source = "from gregoreo.query.domain import x\n"
    assert _lines(tmp_path, {"gregoreo/ingest/infrastructure/a.py": source}) == [
        _import("gregoreo.ingest.infrastructure.a", "gregoreo.query.domain", 3)
    ]
    source = "from gregoreo.facts.domain import x\nfrom gregoreo.ingest.domain import y\n"
    assert _lines(tmp_path, {"gregoreo/ingest/infrastructure/a.py": source}) == []


def test_facts_imports_no_process(tmp_path: Path) -> None:
    source = "from gregoreo.ingest.application import x\n"
    assert _lines(tmp_path, {"gregoreo/facts/infrastructure/a.py": source}) == [
        _import("gregoreo.facts.infrastructure.a", "gregoreo.ingest.application", 3)
    ]


def test_verify_imports_facts_ingest_and_compact_only(tmp_path: Path) -> None:
    source = "import gregoreo.compact\nimport gregoreo.ingest.application\nimport gregoreo.facts\n"
    assert _lines(tmp_path, {"gregoreo/verify/x.py": source}) == []
    assert _lines(tmp_path, {"gregoreo/verify/x.py": "import gregoreo.query\n"}) == [
        _import("gregoreo.verify.x", "gregoreo.query", 3)
    ]


def test_define_imports_facts_only(tmp_path: Path) -> None:
    # Were it to need more, the page of the port would not be enough for a client.
    files = {
        "gregoreo/define/x.py": (
            "from gregoreo.facts.infrastructure import wal\n"
            "import gregoreo.ingest.application.config\n"
            "import gregoreo.query.domain\n"
            "import gregoreo.gateway\n"
        )
    }
    assert _lines(tmp_path, files) == [
        _import("gregoreo.define.x", "gregoreo.ingest.application.config", 3),
        _import("gregoreo.define.x", "gregoreo.query.domain", 3),
        _import("gregoreo.define.x", "gregoreo.gateway", 3),
    ]


def test_a_relative_import_is_held_to_the_same_rules(tmp_path: Path) -> None:
    source = "from ...query.domain import x\n"
    assert _lines(tmp_path, {"gregoreo/ingest/infrastructure/a.py": source}) == [
        _import("gregoreo.ingest.infrastructure.a", "gregoreo.query.domain", 3)
    ]
    source = "from ..domain import x\nfrom . import b\n"
    assert _lines(tmp_path, {"gregoreo/ingest/infrastructure/a.py": source}) == []


# Rule 4.


def test_a_domain_imports_only_the_standard_library_and_domains(tmp_path: Path) -> None:
    assert _lines(tmp_path, {"gregoreo/query/domain/a.py": "import numpy\n"}) == [
        _import("gregoreo.query.domain.a", "numpy", 4),
        _import("gregoreo.query.domain.a", "numpy", 8),
    ]
    source = "from gregoreo.query.application import x\n"
    assert _lines(tmp_path, {"gregoreo/query/domain/a.py": source}) == [
        _import("gregoreo.query.domain.a", "gregoreo.query.application", 4)
    ]
    source = (
        "import socket\nimport time\nfrom gregoreo.facts.domain import x\n"
        "from gregoreo.query.domain import y\nfrom . import b\n"
    )
    assert _lines(tmp_path, {"gregoreo/query/domain/a.py": source}) == []


def test_facts_domain_imports_no_infrastructure(tmp_path: Path) -> None:
    source = "from ..infrastructure import wal\n"
    assert _lines(
        tmp_path, {"gregoreo/facts/domain/sub/a.py": "from ...infrastructure import wal\n"}
    ) == [
        _import("gregoreo.facts.domain.sub.a", "gregoreo.facts.infrastructure", 4),
        _import("gregoreo.facts.domain.sub.a", "gregoreo.facts.infrastructure.wal", 4),
    ]
    assert _lines(tmp_path, {"gregoreo/facts/domain/a.py": source}) == [
        _import("gregoreo.facts.domain.a", "gregoreo.facts.infrastructure", 4),
        _import("gregoreo.facts.domain.a", "gregoreo.facts.infrastructure.wal", 4),
    ]


# Rule 5.


@pytest.mark.parametrize(
    ("source", "target"),
    [
        (
            "from gregoreo.facts.infrastructure.medium import Medium\n",
            "gregoreo.facts.infrastructure.medium",
        ),
        ("import gregoreo.ingest.infrastructure\n", "gregoreo.ingest.infrastructure"),
        (
            "def f():\n    from gregoreo.ingest.infrastructure import w\n",
            "gregoreo.ingest.infrastructure",
        ),
        (
            "from typing import TYPE_CHECKING\n"
            "if TYPE_CHECKING:\n    from gregoreo.ingest.infrastructure import w\n",
            "gregoreo.ingest.infrastructure",
        ),
        ("from gregoreo.ingest import open_store\n", "gregoreo.ingest"),
        ("from .. import open_store\n", "gregoreo.ingest"),
    ],
)
def test_an_application_imports_no_infrastructure_and_no_facade(
    tmp_path: Path, source: str, target: str
) -> None:
    assert _lines(tmp_path, {"gregoreo/ingest/application/a.py": source}) == [
        _import("gregoreo.ingest.application.a", target, 5)
    ]


@pytest.mark.parametrize(
    ("module", "source", "target"),
    [
        (
            "gregoreo/ingest/application/a.py",
            "from gregoreo.ingest.helper import h\n",
            "gregoreo.ingest.helper",
        ),
        (
            "gregoreo/deliver/application/a.py",
            "from gregoreo.deliver.compose import c\n",
            "gregoreo.deliver.compose",
        ),
    ],
)
def test_an_application_imports_no_module_beside_its_layers(
    tmp_path: Path, module: str, source: str, target: str
) -> None:
    # A helper directly under P/ (a composition root among them) is no layer.
    files = {
        module: source,
        "gregoreo/deliver/__init__.py": "",
        "gregoreo/deliver/README.md": "# deliver\n",
        "gregoreo/deliver/docs/notes.md": "Notes.\n",
    }
    name = module.removesuffix(".py").replace("/", ".")
    assert _lines(tmp_path, files) == [_import(name, target, 5)]


def test_an_application_imports_no_adapter_of_its_own(tmp_path: Path) -> None:
    source = "from gregoreo.ingest.adapters.port import x\n"
    assert _lines(tmp_path, {"gregoreo/ingest/application/a.py": source}) == [
        _import("gregoreo.ingest.application.a", "gregoreo.ingest.adapters.port", 5),
        _import("gregoreo.ingest.application.a", "gregoreo.ingest.adapters.port", 6),
    ]


def test_an_application_reaches_infrastructure_through_a_named_submodule(tmp_path: Path) -> None:
    # `from X import Y` imports X.Y when it is a module.
    files = {
        "gregoreo/ingest/infrastructure/writer.py": "",
        "gregoreo/ingest/application/a.py": "from gregoreo.ingest.infrastructure import writer\n",
    }
    assert _lines(tmp_path, files) == [
        _import("gregoreo.ingest.application.a", "gregoreo.ingest.infrastructure", 5),
        _import("gregoreo.ingest.application.a", "gregoreo.ingest.infrastructure.writer", 5),
    ]


def test_an_application_imports_its_own_layer_and_the_domains(tmp_path: Path) -> None:
    source = (
        "import json\nfrom gregoreo.ingest.application.store import x\n"
        "from gregoreo.facts.domain import y\nfrom .chart import z\n"
        # A comment or a string naming the infrastructure is no import.
        "# infrastructure/status.py\nX = 'gregoreo.ingest.infrastructure'\n"
    )
    assert _lines(tmp_path, {"gregoreo/ingest/application/a.py": source}) == []


GATEWAY = {
    "gregoreo/gateway/__init__.py": "",
    "gregoreo/gateway/README.md": "# gateway\n",
    "gregoreo/gateway/docs/notes.md": "Notes.\n",
    "gregoreo/gateway/adapters/port/__init__.py": "",
}
DELIVER = {
    "gregoreo/deliver/__init__.py": "",
    "gregoreo/deliver/README.md": "# deliver\n",
    "gregoreo/deliver/docs/notes.md": "Notes.\n",
    "gregoreo/deliver/adapters/port/__init__.py": "",
}


@pytest.mark.parametrize("other", ["ingest", "query", "compact", "deliver"])
def test_the_gateway_imports_no_other_process(tmp_path: Path, other: str) -> None:
    # It speaks to `ingest` by the port's page alone, as any other client does.
    target = f"gregoreo.{other}.domain"
    files = {**GATEWAY, "gregoreo/gateway/adapters/port/x.py": f"import {target}\n"}
    assert _lines(tmp_path, files) == [_import("gregoreo.gateway.adapters.port.x", target, 3)]


def test_the_gateway_s_core_imports_no_adapter_and_its_composition_root_does(
    tmp_path: Path,
) -> None:
    source = "from gregoreo.gateway.adapters.port import x\n"
    target = "gregoreo.gateway.adapters.port"
    assert _lines(tmp_path, {**GATEWAY, "gregoreo/gateway/compose.py": source}) == []
    assert _lines(tmp_path, {**GATEWAY, "gregoreo/gateway/application/a.py": source}) == [
        _import("gregoreo.gateway.application.a", target, rule) for rule in (5, 6)
    ]
    assert _lines(tmp_path, {**GATEWAY, "gregoreo/gateway/domain/a.py": source}) == [
        _import("gregoreo.gateway.domain.a", target, rule) for rule in (4, 6)
    ]


DELIVER = {
    "gregoreo/deliver/__init__.py": "",
    "gregoreo/deliver/README.md": "# deliver\n",
    "gregoreo/deliver/docs/notes.md": "Notes.\n",
    "gregoreo/deliver/adapters/journal/__init__.py": "",
    "gregoreo/deliver/infrastructure/__init__.py": "",
}


@pytest.mark.parametrize(
    ("layer", "target", "rules"),
    [
        ("domain", "gregoreo.deliver.adapters.journal", (4, 6)),
        ("domain", "gregoreo.deliver.infrastructure", (4,)),
        ("application", "gregoreo.deliver.adapters.journal", (5, 6)),
        ("application", "gregoreo.deliver.infrastructure", (5,)),
    ],
)
def test_deliver_s_core_imports_no_adapter_and_no_infrastructure(
    tmp_path: Path, layer: str, target: str, rules: tuple[int, int] | tuple[int]
) -> None:
    # deliver's hexagon: its domain and application import neither the
    # journal adapter nor an infrastructure; only deliver/compose.py wires them.
    files = {**DELIVER, f"gregoreo/deliver/{layer}/x.py": f"import {target}\n"}
    importer = f"gregoreo.deliver.{layer}.x"
    assert _lines(tmp_path, files) == [_import(importer, target, rule) for rule in rules]


def test_deliver_s_core_imports_its_domain_and_facts_domain(tmp_path: Path) -> None:
    files = {
        **DELIVER,
        "gregoreo/deliver/domain/audit_position.py": "from gregoreo.facts.domain.audit import AuditEntry\n",
        "gregoreo/deliver/application/deliverer.py": (
            "from gregoreo.deliver.domain.audit_position import AuditPosition\n"
            "from gregoreo.deliver.application.ports import AuditSource\n"
        ),
        "gregoreo/deliver/application/ports.py": "",
        "gregoreo/deliver/adapters/audit/followed_audit.py": (
            "from gregoreo.facts.infrastructure.audit_follower import AuditFollower\n"
        ),
        "gregoreo/facts/infrastructure/audit_follower.py": "",
    }
    assert _lines(tmp_path, files) == []


# Rules 6 and 7.


def test_the_core_never_imports_its_adapters(tmp_path: Path) -> None:
    source = "from gregoreo.query.adapters.http import serve\n"
    for module in ("gregoreo/query/infrastructure/a.py", "gregoreo/query/__init__.py"):
        name = module.removesuffix(".py").removesuffix("/__init__").replace("/", ".")
        assert _lines(tmp_path, {module: source}) == [
            _import(name, "gregoreo.query.adapters.http", 6)
        ]


def test_only_the_named_composition_roots_import_adapters(tmp_path: Path) -> None:
    source = "from gregoreo.query.adapters.http import serve\n"
    assert _lines(tmp_path, {"gregoreo/query/compose.py": source}) == [
        _import("gregoreo.query.compose", "gregoreo.query.adapters.http", 6)
    ]


def test_the_composition_roots_import_adapters(tmp_path: Path) -> None:
    files = {
        "gregoreo/__main__.py": "from gregoreo.query.adapters.http import serve\n",
        "gregoreo/deliver/compose.py": "from gregoreo.deliver.adapters.journal import Journal\n",
        "gregoreo/deliver/README.md": "# deliver\n",
        "gregoreo/deliver/docs/notes.md": "Notes.\n",
        "gregoreo/query/adapters/http/a.py": "from gregoreo.query.adapters.http import b\n",
    }
    assert _lines(tmp_path, files) == []


def test_an_adapter_imports_no_other_adapter(tmp_path: Path) -> None:
    source = "from gregoreo.query.adapters.cli import explain\n"
    assert _lines(tmp_path, {"gregoreo/query/adapters/http/a.py": source}) == [
        _import("gregoreo.query.adapters.http.a", "gregoreo.query.adapters.cli", 7)
    ]


# Rule 8.


def test_only_an_adapter_imports_another_library_and_only_lazily(tmp_path: Path) -> None:
    adapter = "gregoreo/ingest/adapters/port/a.py"
    assert _lines(tmp_path, {adapter: "import requests\n"}) == [
        _import("gregoreo.ingest.adapters.port.a", "requests", 8)
    ]
    assert _lines(tmp_path, {adapter: "def f():\n    import requests\n"}) == []
    lazy = "def f():\n    import requests\n"
    assert _lines(tmp_path, {"gregoreo/query/infrastructure/a.py": lazy}) == [
        _import("gregoreo.query.infrastructure.a", "requests", 8)
    ]


# Rule 9.


def _call(module: str, callee: str, line: int) -> str:
    return f"{module}: calls {callee} without read_only=True on line {line} (rule 9: {RULES[9]})"


@pytest.mark.parametrize(
    "source",
    [
        "m = DiskMedium(path, base_of)\n",
        "m = DiskMedium(path, read_only=False)\n",
        "m = d.DiskMedium(path)\n",
    ],
)
def test_a_writable_medium_outside_ingest_is_refused(tmp_path: Path, source: str) -> None:
    assert _lines(tmp_path, {"gregoreo/query/x.py": source}) == [
        _call("gregoreo.query.x", "DiskMedium", 1)
    ]


def test_a_writable_medium_in_a_module_beside_the_allowed_writers_is_refused(
    tmp_path: Path,
) -> None:
    assert _lines(tmp_path, {"gregoreo/facts/infrastructure/x.py": "m = DiskMedium(p)\n"}) == [
        _call("gregoreo.facts.infrastructure.x", "DiskMedium", 1)
    ]


def _log_opened(module: str, line: int) -> str:
    return f"{module}: opens a LogWriter, not a LogReader, on line {line} (rule 9: {RULES[9]})"


@pytest.mark.parametrize(
    "module",
    ["gregoreo.query.x", "gregoreo.compact.x", "gregoreo.verify.x", "gregoreo.facts.domain.x"],
)
@pytest.mark.parametrize("arguments", ["medium", "medium, full_read=True, read_only=True"])
def test_a_log_that_writes_outside_ingest_is_refused_read_only_too(
    tmp_path: Path, module: str, arguments: str
) -> None:
    source = f"import os\n\nlog = LogWriter({arguments})\n"
    assert _lines(tmp_path, {module.replace(".", "/") + ".py": source}) == [_log_opened(module, 3)]


@pytest.mark.parametrize(
    "path", ["gregoreo/verify/__init__.py", "gregoreo/facts/infrastructure/wal.py"]
)
def test_no_module_is_exempt_from_opening_a_log_as_a_reader(tmp_path: Path, path: str) -> None:
    # verify's store reads through a LogReader too, and an allowed writer is
    # allowed a medium, not a log.
    source = f"{CLEAN[path]}log = LogWriter(medium, full_read=True, read_only=True)\n"
    module = path.removesuffix(".py").removesuffix("/__init__").replace("/", ".")
    assert _lines(tmp_path, {path: source}) == [_log_opened(module, CLEAN[path].count("\n") + 1)]


@pytest.mark.parametrize(
    "source",
    [
        "from gregoreo.ingest.infrastructure.log_writer import LogWriter as W\nlog = W(medium)\n",
        "def f():\n    import gregoreo.ingest.infrastructure.log_writer\n",
        "from gregoreo.ingest.infrastructure import log_writer\n",
    ],
)
@pytest.mark.parametrize("module", ["gregoreo.query.x", "gregoreo.verify.x", "gregoreo.facts.x"])
def test_the_log_that_writes_is_imported_by_ingest_alone(
    tmp_path: Path, module: str, source: str
) -> None:
    lines = _lines(tmp_path, {module.replace(".", "/") + ".py": source})
    held = [line for line in lines if "(rule 9: " in line]
    # Its name too, where the import gives it.
    named = [f"{module}: imports LogWriter on line 1 (rule 9: {RULES[9]})"]
    assert held == [
        f"{module}: imports {LOG_WRITER!r}, the log that writes (rule 9: {RULES[9]})",
        *(named if "import LogWriter" in source else []),
    ]
    # verify may import ingest (rule 3), so this rule alone holds it.
    assert (lines == held) == (module == "gregoreo.verify.x")
    files = {"gregoreo/ingest/infrastructure/x.py": source, "gregoreo/__main__.py": source}
    assert _lines(tmp_path, files) == []


@pytest.mark.parametrize("part", LOG_WRITER_PARTS)
def test_a_part_of_the_log_that_writes_is_ingest_s_alone(tmp_path: Path, part: str) -> None:
    source = f"import {part}\n"
    assert _lines(tmp_path, {"gregoreo/verify/x.py": source}) == [
        f"gregoreo.verify.x: imports {part!r}, the log that writes (rule 9: {RULES[9]})"
    ]
    assert _lines(tmp_path, {"gregoreo/ingest/x.py": source}) == []


@pytest.mark.parametrize("part", LOG_WRITER_PARTS)
def test_a_part_of_the_log_that_writes_does_not_know_it(part: str) -> None:
    # One way only: a part that asked the log back would be the class whole,
    # over two files.
    path = _modules(ROOT).get(part)
    assert path is not None, f"{part} is not there"
    known = imports(path.read_text(encoding="utf-8"), part)
    assert [t for t in known if any(_under(t, m) for m in (LOG_WRITER, *LOG_WRITER_PARTS))] == []


@pytest.mark.parametrize("name", ["LogWriter", *LOG_OPENERS])
@pytest.mark.parametrize(
    ("source", "what"),
    [
        ("from gregoreo.ingest import {0} as o\no(medium)\n", ["{root}", "imports {0} on line 1"]),
        ("from ..ingest import {0} as o\no(medium)\n", ["{root}", "imports {0} on line 1"]),
        ("import gregoreo.ingest\no = gregoreo.ingest.{0}\n", ["{root}", "names {0} on line 2"]),
        # By a module below the root, which may be imported.
        (
            "from gregoreo.ingest.application import {0} as o\no(medium)\n",
            ["imports {0} on line 1"],
        ),
        (
            "import gregoreo.ingest.application\no = gregoreo.ingest.{0}\n",
            ["names {0} on line 2"],
        ),
    ],
    ids=["root", "relative", "root's attribute", "another module", "attribute"],
)
def test_verify_takes_no_log_that_writes_from_ingest(
    tmp_path: Path, name: str, source: str, what: list[str]
) -> None:
    # verify may import ingest (rule 3), whose root holds the log and its openers.
    root = "imports the root of ingest, which opens a log that writes"
    files = {"gregoreo/ingest/__init__.py": "", "gregoreo/ingest/application/a.py": ""}
    written = source.format(name)
    assert _lines(tmp_path, {**files, "gregoreo/verify/x.py": written}) == [
        f"gregoreo.verify.x: {part.format(name, root=root)} (rule 9: {RULES[9]})" for part in what
    ]
    if ".." not in written:
        assert _lines(tmp_path, {**files, "gregoreo/__main__.py": written}) == []


def test_verify_takes_the_log_that_writes_by_no_longer_path(tmp_path: Path) -> None:
    source = (
        "import gregoreo.ingest\n"
        "W = gregoreo.ingest.infrastructure.log_writer.LogWriter\n"
        "log = W(medium)\n"
    )
    assert _lines(tmp_path, {"gregoreo/verify/x.py": source}) == [
        "gregoreo.verify.x: imports the root of ingest, which opens a log that writes"
        f" (rule 9: {RULES[9]})",
        f"gregoreo.verify.x: names LogWriter on line 2 (rule 9: {RULES[9]})",
        f"gregoreo.verify.x: names {LOG_WRITER} on line 2 (rule 9: {RULES[9]})",
    ]


@pytest.mark.parametrize("module", [LOG_WRITER, *LOG_WRITER_PARTS])
@pytest.mark.parametrize("use", ["w = {}\n", "w = {}.anything\n", "{}.anything(medium).more()\n"])
def test_verify_names_no_part_of_the_log_that_writes(tmp_path: Path, module: str, use: str) -> None:
    # Reachable from the package's name once anything below ingest's root is imported.
    source = "import gregoreo.ingest.application\n" + use.format(module)
    files = {"gregoreo/ingest/application/a.py": "", "gregoreo/verify/x.py": source}
    assert _lines(tmp_path, files) == [
        f"gregoreo.verify.x: names {module} on line 2 (rule 9: {RULES[9]})"
    ]


def test_verify_may_import_what_lies_below_ingest_s_root(tmp_path: Path) -> None:
    source = (
        "from gregoreo.ingest.application import TimeSeriesStore\n"
        "from gregoreo.ingest.application.config import Config\n"
        "import gregoreo.ingest.application.config\n"
    )
    files = {"gregoreo/ingest/application/config.py": "", "gregoreo/verify/x.py": source}
    assert _lines(tmp_path, files) == []


@pytest.mark.parametrize("opener", LOG_OPENERS)
def test_an_opener_of_ingest_s_is_called_by_no_other_name_either(
    tmp_path: Path, opener: str
) -> None:
    assert _lines(tmp_path, {"gregoreo/verify/x.py": f"store = {opener}(medium)\n"}) == [
        f"gregoreo.verify.x: calls {opener}, which opens a log that writes, on line 1"
        f" (rule 9: {RULES[9]})"
    ]


@pytest.mark.parametrize(
    ("module", "source"),
    [
        ("gregoreo/query/x.py", "m = DiskMedium(path, base_of, read_only=True)\n"),
        ("gregoreo/query/x.py", "log = LogReader(medium, full_read=True)\n"),
        ("gregoreo/ingest/x.py", "m = DiskMedium(path, base_of)\n"),
        ("gregoreo/ingest/x.py", "log = LogWriter(medium)\n"),
        ("gregoreo/__main__.py", "m = DiskMedium(data, base_of)\n"),
        ("gregoreo/query/x.py", '"""Opens DiskMedium(path, base_of) read-only."""\n'),
    ],
)
def test_a_reader_ingest_and_the_launcher_are_accepted(
    tmp_path: Path, module: str, source: str
) -> None:
    assert _lines(tmp_path, {module: source}) == []


@pytest.mark.parametrize(
    ("source", "named"),
    [
        ("found = LogReader(medium).take_over()\n", "take_over"),
        ("begun = LogReader(medium).take_begun()\n", "take_begun"),
        ("take = reader.take_over\n", "take_over"),
        ("log = OpenLog(medium)\n", "OpenLog"),
        ("log = open_log.OpenLog(medium)\n", "OpenLog"),
        ("audit = AuditLog(WriteAheadLog(path))\n", "WriteAheadLog"),
        ("W = wal.WriteAheadLog\n", "WriteAheadLog"),
        ("M = DiskMedium\n", "DiskMedium"),
        ("m = functools.partial(DiskMedium, path)()\n", "DiskMedium"),
        ("M = disk_medium.DiskMedium\n", "DiskMedium"),
    ],
)
@pytest.mark.parametrize("module", ["gregoreo.query.x", "gregoreo.verify.x", "gregoreo.facts.x"])
def test_what_writes_a_file_of_the_log_is_not_named_outside_ingest(
    tmp_path: Path, module: str, source: str, named: str
) -> None:
    # facts/ holds the classes of the files, which every process may import.
    path = module.replace(".", "/") + ".py"
    held = [line for line in _lines(tmp_path, {path: source}) if "(rule 9: " in line]
    assert held == [f"{module}: names {named} on line 1 (rule 9: {RULES[9]})"]
    for writer in ("gregoreo/ingest/x.py", "gregoreo/__main__.py"):
        assert _lines(tmp_path, {writer: source}) == []


@pytest.mark.parametrize(
    ("path", "source"),
    [
        (
            "gregoreo/facts/infrastructure/log_reader.py",
            "log: OpenLog = OpenLog(medium)\ndef take_over(self): ...\n",
        ),
        (
            "gregoreo/facts/infrastructure/disk_medium.py",
            "def __enter__(self) -> DiskMedium: ...\n"
            "def open(self) -> WriteAheadLog:\n    return WriteAheadLog(path, read_only=True)\n",
        ),
        (
            "gregoreo/query/x.py",
            "from gregoreo.facts.infrastructure.disk_medium import DiskMedium\n"
            "with DiskMedium(data, base_of, read_only=True) as medium: ...\n",
        ),
    ],
)
def test_the_modules_that_use_a_file_s_class_as_they_must_are_accepted(
    tmp_path: Path, path: str, source: str
) -> None:
    assert _lines(tmp_path, {path: CLEAN.get(path, "") + source}) == []


@pytest.mark.parametrize("path", list(ALLOWED_WRITERS))
def test_an_allowed_writer_without_a_read_only_parameter_is_stale(
    tmp_path: Path, path: str
) -> None:
    source = CLEAN[path].replace(WRITABLE, "def open_it(path):\n    return path\n")
    assert _lines(tmp_path, {path: source}) == [
        f"{path}: a stale exception, it defines no read_only parameter"
        f" ({ALLOWED_WRITERS[path]}) (rule 9: {RULES[9]})"
    ]


# Rule 10.


def test_a_package_without_a_readme_is_refused(tmp_path: Path) -> None:
    root = _tree(tmp_path, {})
    (root / "gregoreo/query/README.md").unlink()
    assert violations(root) == [f"gregoreo/query: no README.md (rule 10: {RULES[10]})"]


def test_a_package_with_an_empty_docs_is_refused(tmp_path: Path) -> None:
    root = _tree(tmp_path, {})
    (root / "gregoreo/compact/docs/notes.md").unlink()
    assert violations(root) == [f"gregoreo/compact/docs: holds no .md (rule 10: {RULES[10]})"]


def test_a_directory_that_is_no_package_is_refused(tmp_path: Path) -> None:
    assert _lines(tmp_path, {"gregoreo/query/assets/logo.svg": ""}) == [
        f"gregoreo/query/assets: not a Python package (rule 10: {RULES[10]})"
    ]


def test_docs_and_static_are_no_packages(tmp_path: Path) -> None:
    files = {
        "gregoreo/query/adapters/http/a.py": "",
        "gregoreo/query/adapters/http/static/js/app.js": "",
        "gregoreo/query/docs/images/a.svg": "",
    }
    assert _lines(tmp_path, files) == []


# Rule 11.


def test_a_package_doc_does_not_define_a_glossary_term(tmp_path: Path) -> None:
    readme = "# query\n\n**Evidence (the evidence contract).** Again, here.\n"
    assert _lines(tmp_path, {"gregoreo/query/README.md": readme}) == [
        "gregoreo/query/README.md: opens a paragraph with the glossary's headword"
        f" '**Evidence (the evidence contract).**' (rule 11: {RULES[11]})"
    ]
    doc = "Text.\n\n**Evidence.** A shorter bold run.\n\nIt names **Evidence (the evidence contract).**\n"
    assert _lines(tmp_path, {"gregoreo/query/docs/notes.md": doc}) == []


# Rule 12.


def _reach(module: str, chain: str) -> str:
    target = chain.rsplit(" -> ", 1)[1]
    return f"{module}: reaches {target!r} through {chain} (rule 12: {RULES[12]})"


def test_ingest_imports_no_col_module(tmp_path: Path) -> None:
    source = "import gregoreo.facts.infrastructure.column_codec\n"
    assert _lines(tmp_path, {"gregoreo/ingest/x.py": source}) == [
        _reach(
            "gregoreo.ingest.x", "gregoreo.ingest.x -> gregoreo.facts.infrastructure.column_codec"
        )
    ]


def test_ingest_reaches_no_col_module_through_another_module(tmp_path: Path) -> None:
    files = {
        "gregoreo/facts/infrastructure/helper.py": "from gregoreo.facts.infrastructure import compacted\n",
        "gregoreo/ingest/x.py": "from gregoreo.facts.infrastructure.helper import y\n",
    }
    assert _lines(tmp_path, files) == [
        _reach(
            "gregoreo.ingest.x",
            "gregoreo.ingest.x -> gregoreo.facts.infrastructure.helper"
            " -> gregoreo.facts.infrastructure.compacted",
        )
    ]


def test_ingest_reaches_a_col_module_through_a_package_init(tmp_path: Path) -> None:
    # Python runs gregoreo/facts/infrastructure/__init__.py to import wal.
    files = {
        "gregoreo/facts/infrastructure/__init__.py": "from . import compacted\n",
        "gregoreo/ingest/x.py": "from gregoreo.facts.infrastructure.wal import open_it\n",
    }
    assert _lines(tmp_path, files) == [
        _reach(
            "gregoreo.ingest.x",
            "gregoreo.ingest.x -> gregoreo.facts.infrastructure.wal"
            " -> gregoreo.facts.infrastructure -> gregoreo.facts.infrastructure.compacted",
        )
    ]


def test_a_path_through_an_allowed_module_is_not_reported(tmp_path: Path) -> None:
    source = "from gregoreo.ingest.infrastructure.log_writer import LogWriter\n"
    assert _lines(tmp_path, {"gregoreo/ingest/x.py": source}) == []


@pytest.mark.parametrize("path", list(COL_ALLOWED))
def test_an_allowed_module_that_imports_no_col_module_is_stale(tmp_path: Path, path: str) -> None:
    assert _lines(tmp_path, {path: ""}) == [
        f"{path}: a stale exception, it imports no .col module ({COL_ALLOWED[path]})"
        f" (rule 12: {RULES[12]})"
    ]


# Every rule at once.


def test_the_failure_names_every_violation(tmp_path: Path) -> None:
    files = {
        "gregoreo/ingest/application/a.py": "from gregoreo.ingest.infrastructure import w\n",
        "gregoreo/query/domain/b.py": "from gregoreo.query.application import c\n",
    }
    assert _lines(tmp_path, files) == [
        _import("gregoreo.ingest.application.a", "gregoreo.ingest.infrastructure", 5),
        _import("gregoreo.query.domain.b", "gregoreo.query.application", 4),
    ]


@pytest.mark.parametrize(
    ("source", "target"),
    [
        ("import threading\n", "threading"),
        ("import queue\n", "queue"),
        ("from concurrent.futures import Future\n", "concurrent.futures"),
        ("from concurrent import futures\n", "concurrent"),
        ("import multiprocessing.pool\n", "multiprocessing.pool"),
        ("def f():\n    import asyncio\n", "asyncio"),
    ],
)
def test_a_process_of_one_thread_imports_nothing_of_threads(
    tmp_path: Path, source: str, target: str
) -> None:
    files = {
        **GATEWAY,
        **DELIVER,
        "gregoreo/ingest/infrastructure/x.py": source,
        "gregoreo/gateway/adapters/port/x.py": source,
        "gregoreo/deliver/adapters/port/x.py": source,
    }
    assert _lines(tmp_path, files) == [
        _import("gregoreo.deliver.adapters.port.x", target, 13),
        _import("gregoreo.gateway.adapters.port.x", target, 13),
        _import("gregoreo.ingest.infrastructure.x", target, 13),
    ]


@pytest.mark.parametrize("process", ONE_THREAD)
def test_a_process_of_one_thread_hands_no_work_to_another(tmp_path: Path, process: str) -> None:
    # Through an event loop it was given: no import names a thread.
    source = "async def f(loop):\n    await loop.run_in_executor(None, f)\n    await to_thread(f)\n"
    lines = _lines(tmp_path, {**GATEWAY, **DELIVER, f"gregoreo/{process}/application/x.py": source})
    subject = f"gregoreo.{process}.application.x"
    assert lines == [
        f"{subject}: calls run_in_executor on line 2 (rule 13: {RULES[13]})",
        f"{subject}: calls to_thread on line 3 (rule 13: {RULES[13]})",
    ]


def test_only_the_stop_flag_of_deliver_is_let_through(tmp_path: Path) -> None:
    flag = {"gregoreo/deliver/compose.py": "import threading\n"}
    assert _lines(tmp_path, {**DELIVER, **flag}) == []
    other = {"gregoreo/deliver/compose.py": "import threading\nimport queue\n"}
    assert _lines(tmp_path, {**DELIVER, **other}) == [
        _import("gregoreo.deliver.compose", "queue", 13)
    ]


def test_another_process_may_have_threads(tmp_path: Path) -> None:
    assert _lines(tmp_path, {"gregoreo/query/x.py": "import threading\n"}) == []


@pytest.mark.parametrize(
    ("source", "target"),
    [
        ("from http.server import HTTPServer\n", "http.server"),
        ("def f():\n    import http.client\n", "http.client"),
        ("from urllib.parse import parse_qs\n", "urllib.parse"),
        ("import socketserver\n", "socketserver"),
    ],
)
def test_ingest_imports_nothing_of_http(tmp_path: Path, source: str, target: str) -> None:
    files = {
        **GATEWAY,
        "gregoreo/ingest/adapters/port/x.py": source,
        "gregoreo/gateway/adapters/http/x.py": source,  # HTTP is the gateway's
    }
    assert _lines(tmp_path, files) == [_import("gregoreo.ingest.adapters.port.x", target, 14)]
