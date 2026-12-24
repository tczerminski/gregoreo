"""The gates' exceptions (ADR 0068): every `# type: ignore[code]` and every
`typing.cast` in gregoreo/, tests/ and bench/, and every `# pragma: no cover`
and `# pragma: no branch` in gregoreo/, listed; and in gregoreo/ the other
escape hatches: every explicit `Any` (a `Callable[..., X]` too), every function returning a `TypeGuard`
or a `TypeIs`, every `getattr` of a literal name and every `# noqa`.

The gate runs mypy at its strictest; an ignore or a cast is a place it is
told not to look, an `Any` a value it checks nothing of, a `TypeGuard` a
narrowing it takes on trust, a `getattr` of a name a read it cannot see.
Each one needs a why-comment and an entry here, added by the test author
with its reason, so none slips in unread.

Every entry is pinned by its line's text, never its number: the pin names
the code it exempts, and survives edits above it.
"""

import ast
import io
import re
import tokenize
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# A comment mypy reads as an ignore: `# type: ignore` or `# type: ignore[...]`
# at the comment's start (one quoting it in prose is not).
_IGNORE = re.compile(r"#\s*type:\s*ignore(\[[^\]]*\])?")


def _line(path: str, source: str, number: int) -> str:
    return f"{path}: {source.splitlines()[number - 1].strip()}"


def exceptions(sources: dict[str, str]) -> list[str]:
    """`path: <the line, stripped>` for every ignore and every cast, sorted."""
    found: list[str] = []
    for path, source in sources.items():
        found.extend(
            f"{path}: {token.line.strip()}"
            for token in tokenize.generate_tokens(io.StringIO(source).readline)
            if token.type == tokenize.COMMENT and _IGNORE.match(token.string)
        )
        tree = ast.parse(source, path)
        casts = {
            alias.asname or alias.name
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom) and node.module == "typing"
            for alias in node.names
            if alias.name == "cast"
        }
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            function = node.func
            if (isinstance(function, ast.Name) and function.id in casts) or (
                isinstance(function, ast.Attribute)
                and function.attr == "cast"
                and isinstance(function.value, ast.Name)
                and function.value.id == "typing"
            ):
                found.append(_line(path, source, node.lineno))
    return sorted(found)


# A comment coverage reads as an exclusion, with the reason it gives. Both
# kinds: `no cover` takes a line out, `no branch` a line's exit branch, so
# each is a place 100% branch coverage is told not to look.
_PRAGMA = re.compile(r"#\s*pragma:\s*no (cover|branch)\b.*")
# The reason, in parentheses after the pragma.
_REASON = re.compile(r"#\s*pragma:\s*no (cover|branch) \(.+\)")


def pragmas(sources: dict[str, str]) -> list[str]:
    """`path: <the line, stripped>` for every line coverage excludes, sorted.

    The line, not its number: the pin names the code it exempts and the reason
    given, and survives edits above it.
    """
    return sorted(
        f"{path}: {token.line.strip()}"
        for path, source in sources.items()
        for token in tokenize.generate_tokens(io.StringIO(source).readline)
        if token.type == tokenize.COMMENT and _PRAGMA.match(token.string)
    )


def _sources() -> dict[str, str]:
    return {
        str(path.relative_to(ROOT)): path.read_text(encoding="utf-8")
        for directory in ("gregoreo", "tests", "bench")
        for path in sorted((ROOT / directory).rglob("*.py"))
    }


# The ignores the type checker is told, each where a test does on purpose
# what the types rule out, and each with its why-comment at the line. All in
# tests/: gregoreo/ and bench/ have none, and only one file has casts.
IGNORES = [
    # A value of the wrong type, passed on purpose: the run-time refusal of
    # what the annotations already rule out is what the test checks.
    "tests/test_audit_log.py: encode_entry(Audited(0, Escalated()))  # type: ignore[arg-type]",
    "tests/test_composition.py: Refusing().notify(Delivered(0))  # type: ignore[arg-type]",
    "tests/test_composition.py: open_store(medium, _config(), None)  # type: ignore[arg-type]",
    'tests/test_corpus.py: CorpusSeries((("a", 1),), (1,), (0,)),  # type: ignore[arg-type]  # not a string',
    'tests/test_corpus.py: CorpusSeries((("a", "b"),), (1,), (1.0,)),  # type: ignore[arg-type]  # a float is not bits',
    'tests/test_corpus.py: write_corpus(tmp_path / "c", Corpus(meta, ()))  # type: ignore[arg-type]',
    "tests/test_decisions.py: _alert(_check(), 1, {}, before, after)  # type: ignore[arg-type]",
    'tests/test_evidence.py: cause_of_closing("config")  # type: ignore[arg-type]  # not a ClosedBy: refused',
    'tests/test_identity.py: _decided("a", "1", "x", frm, to, 1)  # type: ignore[arg-type]',
    # A write to a frozen or read-only value: refused at run time too.
    "tests/test_decisions.py: change.to_phase = P.FIRING  # type: ignore[misc]",
    "tests/test_decisions.py: alert.to_state = OK  # type: ignore[misc]",
    'tests/test_event_log.py: error.message = "other"  # type: ignore[misc]  # frozen: refused at run time too',
    "tests/test_phases.py: window.count = 2  # type: ignore[misc]  # frozen: refused at run time too",
    "tests/test_series_phase_machine.py: machine.threshold = 1.0  # type: ignore[misc]  # frozen: refused at run time too",
    "tests/test_series_phase_machine.py: check.threshold = 1.0  # type: ignore[misc]  # read-only: refused at run time too",
    "tests/test_series_phase_machine.py: check.debounce = None  # type: ignore[misc]  # read-only: refused at run time too",
    "tests/test_series_phase_machine.py: check.resolve_debounce = None  # type: ignore[misc]  # read-only: refused at run time too",
    "tests/test_series_phase_machine.py: check.max_gap = None  # type: ignore[misc]  # read-only: refused at run time too",
    "tests/test_second_look.py: after.look = F  # type: ignore[misc]  # frozen: refused at run time too",
    "tests/test_status.py: view.quarantined_alerts[check.identity] = 0  # type: ignore[index]  # read-only at run time too",
    # Hostile values: a `__name__` or `__str__` that is no plain str, which
    # their own types rule out; the error value must survive each.
    "tests/test_event_log.py: def __name__(cls) -> str:  # type: ignore[override]",
    "tests/test_event_log.py: def __name__(cls) -> str:  # type: ignore[override]",
    "tests/test_event_log.py: def __name__(cls) -> str:  # type: ignore[override]",
    "tests/test_event_log.py: def __name__(cls) -> int:  # type: ignore[override]",
    "tests/test_event_log.py: def __name__(cls) -> _Sly:  # type: ignore[override]",
    "tests/test_event_log.py: return 42  # type: ignore[return-value]",
    # A parameter with no annotation, which strict mode refuses: the drawn-type
    # check must pass it rather than fail on a missing hint.
    "tests/test_drawn_types.py: def draws(n, m: int) -> None:  # type: ignore[no-untyped-def]",
    # A write to a read-only property, which must fail when it runs too.
    "tests/test_compactor.py: job.state = compactor.Compactor.State.WRITING  # type: ignore[misc]",
    "tests/test_port_connection.py: pair.connection.state = PortServer.Connection.State.CLOSED  # type: ignore[misc]",
    # A `LogReader` where a log that writes is asked for: were it ever accepted,
    # the ignore would be unused, and the gate red.
    "tests/test_store_over_a_reader.py: return reader  # type: ignore[return-value]",
    # Stand-ins a type cannot describe.
    # A subclass of a class made at run time.
    "tests/containers/conftest.py: class Logged(Handler):  # type: ignore[misc]",
    # psutil's Process, whose tuples can't be built.
    "tests/test_stack.py: process: psutil.Process = tree  # type: ignore[assignment]",
    # Nothing behind an HTTP handler's factory: the class reads what it is
    # given only when a request comes, and the test makes none.
    'tests/test_stdlib_overrides.py: "ingest": http_ingest.handler(cast(Any, None), 1.0, cast(Any, None)),',
    'tests/test_stdlib_overrides.py: "ingest": http_ingest.handler(cast(Any, None), 1.0, cast(Any, None)),',
    'tests/test_stdlib_overrides.py: "query": query_http.handler(cast(Any, None), 0.0, 0.0, 1.0),',
]


def test_no_type_check_is_switched_off_unlisted() -> None:
    found = exceptions(_sources())
    assert found == sorted(IGNORES), f"{len(found)} ignores and casts:\n" + "\n".join(found)


# The lines and branches coverage does not see: each is unreachable in a
# test run by construction, and says why. A `case _` after exhaustive cases is not one:
# mypy's exhaustive-match proves the cases, so the arm goes.
PRAGMAS = [
    "gregoreo/facts/domain/checks/check.py: case Samples(n):  # pragma: no branch (the three debounce shapes are every debounce)",
    "gregoreo/facts/domain/checks/series_phase_machine.py: ):  # pragma: no branch (the four variants are every state)",
    "gregoreo/facts/domain/checks/series_phase_machine.py: ):  # pragma: no branch (the seven sample edges are every one)",
    "gregoreo/facts/domain/checks/series_phase_machine.py: case Samples(n):  # pragma: no branch (the three debounce shapes are every debounce)",
    "gregoreo/facts/domain/checks/series_phase_machine.py: case SeriesState.Resolving():  # pragma: no branch (the four variants are every state)",
    "gregoreo/facts/domain/checks/series_state.py: ):  # pragma: no branch (the four variants are every state)",
    "gregoreo/facts/domain/checks/series_state.py: case SeriesPhase.RESOLVING:  # pragma: no branch (the three phases are every phase)",
    "gregoreo/facts/domain/scraping.py: case ():  # pragma: no branch (None, a pair and the empty pair are every undo)",
    "gregoreo/facts/domain/scraping.py: case ScrapersConfigApplied(config):  # pragma: no branch (the two events are every case)",
    "gregoreo/facts/infrastructure/audit_codec.py: case DeliveryRestoredEntry():  # pragma: no branch (the fourteen kinds are every entry)",
    "gregoreo/facts/infrastructure/audit_scanner.py: ):  # pragma: no branch (the three decision kinds are every decision)",
    "gregoreo/facts/infrastructure/column_codec.py: if not isinstance(exponent, int):  # pragma: no cover (finite: refused above)",
    "gregoreo/facts/infrastructure/log_reader.py: if reader is None:  # pragma: no cover (`starts` holds the active segment at least)",
    "gregoreo/facts/infrastructure/wal.py: if TYPE_CHECKING:  # pragma: no cover (only for annotations; see WriteAheadLog.__init__)",
    "gregoreo/ingest/adapters/remote_write/http_ingest.py: def exit_process() -> NoReturn:  # pragma: no cover (it would end the test run)",
    "gregoreo/ingest/application/store.py: ):  # pragma: no branch (the fourteen kinds are every event)",
    "gregoreo/ingest/application/store.py: case None:  # pragma: no branch (a fact of either kind, or none)",
    "gregoreo/ingest/domain/registry.py: case None:  # pragma: no branch (the two shapes and None are every case)",
    "gregoreo/ingest/infrastructure/build_child.py: def main(argv: Sequence[str]) -> int:  # pragma: no cover (runs in the child only)",
    'gregoreo/ingest/infrastructure/build_child.py: if __name__ == "__main__":  # pragma: no cover (runs in the child only)',
    "gregoreo/ingest/infrastructure/compactor.py: if process.stdout is None:  # pragma: no cover (asked for as a pipe)",
    'gregoreo/query/application/fact_text.py: case "delivery":  # pragma: no branch (every kind is a case)',
    "gregoreo/query/application/facts.py: case PhaseEntry():  # pragma: no branch (every entry kind is a case)",
    "gregoreo/query/application/fragments.py: case (  # pragma: no branch (every entry kind is a case)",
    "gregoreo/query/application/series_state.py: case (  # pragma: no branch (every event kind is a case)",
    "gregoreo/query/application/series_state.py: case Recorded():  # pragma: no branch (State.Applied's three are every case)",
]


def test_no_line_is_left_out_of_coverage_unlisted() -> None:
    found = pragmas(
        {path: source for path, source in _sources().items() if path.startswith("gregoreo/")}
    )
    assert found == PRAGMAS, "\n".join(found)


def test_every_pragma_gives_its_reason() -> None:
    found = pragmas(
        {path: source for path, source in _sources().items() if path.startswith("gregoreo/")}
    )
    unexplained = [line for line in found if not _REASON.search(line)]
    assert unexplained == [], "\n".join(unexplained)


def test_a_pragma_is_found_with_its_reason_and_prose_is_not() -> None:
    source = (
        "def f():  # pragma: no cover (why)\n"
        "    match x:\n"
        "        case 1:  # pragma: no branch (every case)\n"
        "            pass\n"
        "# `# pragma: no cover` in prose\n"
        "x = '# pragma: no branch'\n"
    )
    assert pragmas({"m.py": source}) == [
        "m.py: case 1:  # pragma: no branch (every case)",
        "m.py: def f():  # pragma: no cover (why)",
    ]
    assert [bool(_REASON.search(line)) for line in pragmas({"m.py": source})] == [True, True]
    assert not _REASON.search("case 1:  # pragma: no branch")


def test_an_ignore_and_a_cast_are_found_and_prose_is_not() -> None:
    source = (
        "import typing\n"
        "from typing import cast as as_\n"
        "x = 1  # type: ignore[arg-type]\n"
        "y = 2  # type:ignore\n"
        "# or `# type: ignore` at every use\n"
        "z = as_(int, x)\n"
        "w = typing.cast(int, y)\n"
        "v = other.cast(int, y)\n"
    )
    assert exceptions({"m.py": source}) == [
        "m.py: w = typing.cast(int, y)",
        "m.py: x = 1  # type: ignore[arg-type]",
        "m.py: y = 2  # type:ignore",
        "m.py: z = as_(int, x)",
    ]


# --- the other escape hatches, in gregoreo/ -----------------------------------


def _product() -> dict[str, str]:
    return {path: source for path, source in _sources().items() if path.startswith("gregoreo/")}


def anys(sources: dict[str, str]) -> list[str]:
    """`path: <the line, stripped>` for every line that names `typing.Any` in
    code, under any name typing or Any is imported as (its import and prose
    are not), or writes a `Callable[..., X]` (an `Any` of every argument,
    unwritten), once per line, sorted; in a string annotation too (`"Any"`),
    as mypy reads it."""
    found = set()
    for path, source in sources.items():
        tree = ast.parse(source, path)
        names = {
            alias.asname or alias.name
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom) and node.module == "typing"
            for alias in node.names
            if alias.name == "Any"
        }
        # Every name the module binds to typing itself: `import typing as t`.
        modules = {
            alias.asname or alias.name
            for node in ast.walk(tree)
            if isinstance(node, ast.Import)
            for alias in node.names
            if alias.name == "typing"
        }
        # A string in an annotation is the type it spells (`x: "Any"`):
        # parsed, its nodes are read as the annotation's own, at the
        # string's line. A string anywhere else is a value, never a type.
        annotations = [
            annotation
            for node in ast.walk(tree)
            for annotation in (
                [node.annotation]
                if isinstance(node, ast.arg | ast.AnnAssign)
                else [node.returns]
                if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)
                else []
            )
            if annotation is not None
        ]
        nodes: list[tuple[ast.AST, int]] = [
            (node, node.lineno) for node in ast.walk(tree) if isinstance(node, ast.expr)
        ]
        for annotation in annotations:
            for node in ast.walk(annotation):
                if isinstance(node, ast.Constant) and isinstance(node.value, str):
                    try:
                        spelled = ast.parse(node.value, mode="eval")
                    except SyntaxError:  # a Literal's text, no type
                        continue
                    nodes += [(part, node.lineno) for part in ast.walk(spelled)]
        for node, line in nodes:
            if (isinstance(node, ast.Name) and node.id in names) or (
                isinstance(node, ast.Attribute)
                and node.attr == "Any"
                and isinstance(node.value, ast.Name)
                and node.value.id in modules
            ):
                found.add((path, line, _line(path, source, line)))
            if (
                isinstance(node, ast.Subscript)
                and isinstance(node.value, ast.Name | ast.Attribute)
                and (node.value.id if isinstance(node.value, ast.Name) else node.value.attr)
                == "Callable"
                and isinstance(node.slice, ast.Tuple)
                and node.slice.elts
                and isinstance(node.slice.elts[0], ast.Constant)
                and node.slice.elts[0].value is Ellipsis
            ):
                found.add((path, line, _line(path, source, line)))
    return sorted(line for _, _, line in found)


def narrowings(sources: dict[str, str]) -> list[str]:
    """`path: <function> -> <its return annotation>` for every function that
    returns a `TypeGuard[...]` or a `TypeIs[...]`, sorted.

    By name and annotation, not line: a narrowing is a claim the checker
    takes on trust, and what it claims is its signature."""
    found = []
    for path, source in sources.items():
        for node in ast.walk(ast.parse(source, path)):
            if not isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
                continue
            returns = node.returns
            if isinstance(returns, ast.Subscript):
                head = returns.value
                name = (
                    head.id
                    if isinstance(head, ast.Name)
                    else head.attr
                    if isinstance(head, ast.Attribute)
                    else ""
                )
                if name in {"TypeGuard", "TypeIs"}:
                    found.append(f"{path}: {node.name} -> {ast.unparse(returns)}")
    return sorted(found)


def getattrs(sources: dict[str, str]) -> list[str]:
    """`path: <the line, stripped>` for every `getattr(x, "literal", ...)`, sorted:
    a read of a known name that the type checker cannot see."""
    found: list[str] = []
    for path, source in sources.items():
        found.extend(
            _line(path, source, node.lineno)
            for node in ast.walk(ast.parse(source, path))
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "getattr"
            and len(node.args) >= 2
            and isinstance(node.args[1], ast.Constant)
            and isinstance(node.args[1].value, str)
        )
    return sorted(found)


# A comment ruff reads as a suppression, and one that gives its reason in
# parentheses after the codes.
_NOQA = re.compile(r"#\s*noqa\b")
_NOQA_REASON = re.compile(r"#\s*noqa: [A-Z0-9, ]+ \(.+\)")


def noqas(sources: dict[str, str]) -> list[str]:
    """`path: <the line, stripped>` for every `# noqa` comment, sorted."""
    return sorted(
        f"{path}: {token.line.strip()}"
        for path, source in sources.items()
        for token in tokenize.generate_tokens(io.StringIO(source).readline)
        if token.type == tokenize.COMMENT and _NOQA.match(token.string)
    )


# Every explicit `Any` left, each where no type can say more.
ANYS = [
    # signal.signal's handler type is typeshed's private `_HANDLER`: the
    # frame argument is passed through, never read.
    "gregoreo/__main__.py: on_signal: Callable[[int, Any], object] = signal.signal,",
    "gregoreo/__main__.py: server: HTTPServer, on_signal: Callable[[int, Any], object], stop: Callable[[], None]",
    "gregoreo/deliver/compose.py: def run(data: Path, journal: Path, on_signal: Callable[[int, Any], object]) -> int:",
    "gregoreo/gateway/compose.py: def run(socket: Path, host: str, port: int, on_signal: Callable[[int, Any], object]) -> int:",
    # struct.unpack's own return type: the layout, not the checker, says
    # what each field is.
    "gregoreo/facts/infrastructure/audit_codec.py: def _unpack(layout: struct.Struct, body: bytes, pos: int) -> tuple[Any, ...]:",
    "gregoreo/facts/infrastructure/phase_entry_codec.py: def _unpack(layout: struct.Struct, pos: int) -> tuple[Any, ...]:",
    "gregoreo/facts/infrastructure/snapshot_codec.py: def unpack(self, layout: struct.Struct) -> tuple[Any, ...]:",
    # Keys of several kinds (IDs, names, tuples), only compared.
    "gregoreo/facts/infrastructure/snapshot_codec.py: def _strictly_ascending(keys: Sequence[Any], what: str) -> None:",
    # One undo log over three overlays of different key and value types.
    "gregoreo/facts/domain/checks/scratchpad.py: self._open: list[tuple[dict[Any, Any], object, object]] = []",
    "gregoreo/facts/domain/checks/scratchpad.py: self._last: list[tuple[dict[Any, Any], object, object]] | None = None",
    "gregoreo/facts/domain/checks/scratchpad.py: def _put(self, overlay: dict[Any, Any], key: object, value: object) -> None:",
    # The audit table's one erasure: a dict can't tie a key's type to its
    # value's parameter, so each row is checked where it is made (`_row`),
    # and the table holds the checked encoders under this one alias.
    "gregoreo/facts/infrastructure/audit_log.py: type _Encoder = Callable[[Audited, Any], AuditEntry]",
]


def test_no_any_is_left_in_gregoreo_unlisted() -> None:
    found = anys(_product())
    assert found == sorted(ANYS), f"{len(found)} lines with Any:\n" + "\n".join(found)


# Every narrowing left: each has evidence of the type it claims (an
# isinstance of the class it names, or for a protocol the member that makes
# it one: an Observer is a projection whose `observes` is set), never only a
# test of something else.
NARROWINGS = [
    "gregoreo/facts/domain/events.py: holds -> TypeIs[Recorded[E]]",
    "gregoreo/ingest/application/config.py: _is_int -> TypeIs[int]",
    "gregoreo/ingest/application/deciding.py: is_observer -> TypeIs[Observer]",
]


def test_no_type_guard_is_left_in_gregoreo_unlisted() -> None:
    found = narrowings(_product())
    assert found == NARROWINGS, "\n".join(found)


# Every getattr of a literal name: a projection is any object with `apply`,
# and these read what only some projections have (an Observer's
# `observes`, a check's `identity` or `name`), where an isinstance against
# a runtime-checkable Protocol would inspect every member on every call.
GETATTRS = [
    'gregoreo/ingest/application/deciding.py: getattr(q.projection, "identity", None) == identity',
    'gregoreo/ingest/application/deciding.py: observes = getattr(projection, "observes", None)',
    'gregoreo/ingest/application/deciding.py: return getattr(projection, "observes", None) is not None',
    'gregoreo/ingest/application/store.py: name = getattr(projection, "name", type(projection).__name__)',
    'gregoreo/ingest/application/store.py: name = getattr(projection, "name", type(projection).__name__)',
]


def test_no_getattr_of_a_known_name_is_left_in_gregoreo_unlisted() -> None:
    found = getattrs(_product())
    assert found == GETATTRS, "\n".join(found)


# Every lint suppression, each with its reason.
NOQAS = [
    'gregoreo/deliver/adapters/journal/journal.py: self._file = open(path, "a+b")  # noqa: SIM115 (open until close, not a with)',
    "gregoreo/facts/domain/events.py: except Exception:  # noqa: BLE001 (a fallback name)",
    "gregoreo/facts/domain/events.py: except Exception:  # noqa: BLE001 (a fallback text)",
    "gregoreo/facts/infrastructure/medium.py: except BaseException as failure:  # noqa: BLE001 (raised once the others are closed)",
    "gregoreo/ingest/adapters/remote_write/http_ingest.py: except Exception as error:  # noqa: BLE001 (a failed log: exits)",
    "gregoreo/ingest/application/deciding.py: except Exception as error:  # noqa: BLE001 (the store quarantines the check)",
    "gregoreo/ingest/application/store.py: except Exception as error:  # noqa: BLE001 (ends the round, tried again)",
    "gregoreo/ingest/application/store.py: except Exception as error:  # noqa: BLE001 (quarantines the projection)",
    "gregoreo/ingest/application/store.py: except Exception as error:  # noqa: BLE001 (quarantines the projection)",
    "gregoreo/ingest/application/store.py: except Exception as error:  # noqa: BLE001 (quarantines the projection)",
    "gregoreo/ingest/application/store.py: except Exception as error:  # noqa: BLE001 (quarantines the projection)",
    "gregoreo/ingest/infrastructure/build_child.py: except Exception as error:  # noqa: BLE001 (reported to the parent, as a failed build)",
    "gregoreo/ingest/infrastructure/compactor.py: errors = tempfile.TemporaryFile()  # noqa: SIM115 (open until the child ended, not a with)",
    "gregoreo/ingest/infrastructure/compactor.py: process = subprocess.Popen(  # noqa: S603 (this interpreter, a module of gregoreo's)",
    "gregoreo/query/application/single_flight.py: except Exception:  # noqa: BLE001 (raises it as LogRefused, by its text)",
]


def test_no_lint_is_switched_off_in_gregoreo_unlisted() -> None:
    found = noqas(_product())
    assert found == NOQAS, "\n".join(found)


def test_the_census_counts_any_through_every_name_of_typing() -> None:
    # `typing` imported under another name is still typing: its `Any` is the
    # same hatch. A name merely called `typing` that is not the module, or
    # an `Any` of another module, is none.
    source = (
        "import typing as t\n"
        "import typing\n"
        "import other as typing_like\n"
        "a: t.Any = 1\n"
        "b: typing.Any = 1\n"
        "c: typing_like.Any = 1\n"
        "def f(t2: t.Callable[..., int]) -> None: ...\n"
    )
    assert anys({"m.py": source}) == [
        "m.py: a: t.Any = 1",
        "m.py: b: typing.Any = 1",
        "m.py: def f(t2: t.Callable[..., int]) -> None: ...",
    ]


def test_the_census_counts_an_any_quoted_in_an_annotation() -> None:
    # A string annotation is read by mypy as the type it spells: `"Any"` is
    # the same hatch as `Any`, at any depth of an annotation, in a
    # parameter, a return or an annotated assignment. A string that is no
    # annotation (a value) is none, nor is a quoted name of another `Any`,
    # nor a Literal's text that spells no type.
    source = (
        "import typing as t\n"
        "from typing import Any, Callable\n"
        "def f(a: 'Any', b: list['t.Any']) -> 'Callable[..., int]': ...\n"
        "x: 'dict[str, Any]' = {}\n"
        "y: list['int'] = []\n"
        "s = 'Any'\n"
        "z: 'other.Any' = 1\n"
        "def g(c: 'Callable[[int], int]') -> 'int': ...\n"
        "w: Literal['a b'] = 'a b'\n"
    )
    assert anys({"m.py": source}) == [
        "m.py: def f(a: 'Any', b: list['t.Any']) -> 'Callable[..., int]': ...",
        "m.py: x: 'dict[str, Any]' = {}",
    ]


def test_every_noqa_gives_its_reason() -> None:
    unexplained = [line for line in noqas(_product()) if not _NOQA_REASON.search(line)]
    assert unexplained == [], "\n".join(unexplained)


def test_the_census_finds_each_hatch_and_prose_is_not_one() -> None:
    source = (
        "import typing\n"
        "from typing import Any as A, TypeGuard, TypeIs\n"
        "x: A = 1\n"
        "y: dict[A, typing.Any] = {}\n"
        "# Any in prose, and getattr(x, 'name') too\n"
        "def g(v: object) -> TypeGuard[int]: ...\n"
        "def i(v: object) -> typing.TypeIs[str]: ...\n"
        "def n(v: object) -> bool: ...\n"
        "z = getattr(x, 'real', None)\n"
        "w = getattr(x, name)\n"
        "f = open('p')  # noqa: SIM115 (why)\n"
        "s = '# noqa'\n"
        "c: Callable[..., int]\n"
        "d: abc.Callable[..., int]\n"
        "e: Callable[[int], int]\n"
    )
    module = {"m.py": source}
    assert anys(module) == [
        "m.py: c: Callable[..., int]",
        "m.py: d: abc.Callable[..., int]",
        "m.py: x: A = 1",
        "m.py: y: dict[A, typing.Any] = {}",
    ]
    assert narrowings(module) == [
        "m.py: g -> TypeGuard[int]",
        "m.py: i -> typing.TypeIs[str]",
    ]
    assert getattrs(module) == ["m.py: z = getattr(x, 'real', None)"]
    assert noqas(module) == ["m.py: f = open('p')  # noqa: SIM115 (why)"]
    assert _NOQA_REASON.search(noqas(module)[0])
    assert not _NOQA_REASON.search("x  # noqa: N802")
