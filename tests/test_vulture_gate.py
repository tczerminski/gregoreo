"""The dead-code gate: vulture over gregoreo/ finds nothing.

vulture runs as the gates run it (compose.yaml, the CI lint job):

    uv run --locked vulture gregoreo/ vulture_whitelist.py --min-confidence 60 --ignore-decorators @override

A name vulture reports is removed, wired, or kept on purpose. Kept on purpose
means an entry in the whitelist, under one of the groups ADR 0069 names (a
name the standard library reads by name, such as `do_POST` or
`daemon_threads`, or a test seam, among others). vulture offers four other
ways to keep a name, and each would keep a dead one with no reason: a noqa
comment on the definition's line, a `[tool.vulture]` table in the
pyproject.toml of its working directory, the name listed in a module's
`__all__`, and an import alias equal to the name (`from m import x as x`),
each of which vulture counts as a use. The tests below refuse all four.
They do not stop code written to look as if it used a name (a string or a
`getattr` with the name in it, a `_`-prefixed variable holding it): that
is a reviewer's to see, as ADR 0069's threat model says.

The gate's command is held too: compose.yaml's `gates` service and the CI
lint job run exactly `GATE`, so a flag added there (`--exclude`,
`--ignore-names`) or the line dropped from one of them fails here.

The whitelist's format, which these tests read:

- `vulture_whitelist.py` at the repository's root, a Python module that
  vulture reads as code: a name written in it counts as used;
- first a module docstring; then blank lines, full-line `#` comments, and
  entries;
- an entry is one line: the bare name, two spaces, `#`, one space, and the
  reason it is kept, in at least three words, e.g.
  `do_POST  # http.server calls do_<METHOD> by name` (a token such as `x`
  says nothing a reviewer can check);
- one entry per name: vulture matches by name only, so `_.do_POST` or
  `Handler.do_POST` would mean the same as `do_POST`, and a second entry for
  the same name is one nothing needs.

An entry without a reason fails, and so does one nothing needs: with its
line taken out, vulture must report its name. Otherwise a seam that was
removed would leave its entry behind, keeping any new dead code of the same
name out of sight.
"""

import ast
import io
import re
import shutil
import subprocess
import sys
import tokenize
import tomllib
from collections.abc import Callable
from pathlib import Path

from tests.test_ci_partition import parse

ROOT = Path(__file__).resolve().parent.parent
WHITELIST = ROOT / "vulture_whitelist.py"
SETTINGS = ("--min-confidence", "60", "--ignore-decorators", "@override")
GATE = f"uv run --locked vulture gregoreo/ {WHITELIST.name} {' '.join(SETTINGS)}"

# One finding: `path:line: unused <kind> 'name' (N% confidence)`.
_FINDING = re.compile(r"^(?P<path>[^:]+):\d+: .*'(?P<name>[^']+)' \(\d+% confidence")
_ENTRY = re.compile(r"^(?P<name>[A-Za-z_]\w*)  # (?P<reason>\S.*)$")


def vulture(*paths: Path | str, cwd: Path = ROOT, verbose: bool = False) -> str:
    """vulture's report over `paths` with the gate's settings.

    Exit 0 is no finding and 3 is dead code found; anything else (1 a file
    it could not read, 2 a bad argument) is a run that checked nothing, and
    fails here rather than passing as an empty report.
    """
    command = [sys.executable, "-m", "vulture", *map(str, paths), *SETTINGS]
    if verbose:
        command.append("--verbose")
    run = subprocess.run(command, cwd=cwd, capture_output=True, text=True, check=False)
    assert run.returncode in (0, 3), f"vulture exited {run.returncode}:\n{run.stdout}{run.stderr}"
    return run.stdout


def reported(report: str) -> set[str]:
    """The names vulture reports, one per finding line."""
    return {match["name"] for line in report.splitlines() if (match := _FINDING.match(line))}


def entries(text: str) -> tuple[dict[str, int], list[str]]:
    """The whitelist's entries, by name with their line index, and its problems.

    A problem is a line after the docstring that is neither blank, a comment,
    nor a well-formed entry with its reason, or a name entered twice.
    """
    tree = ast.parse(text)
    docstring_end = 0
    if tree.body and isinstance(tree.body[0], ast.Expr):
        value = tree.body[0].value
        if isinstance(value, ast.Constant) and isinstance(value.value, str):
            docstring_end = tree.body[0].end_lineno or 0
    found: dict[str, int] = {}
    problems = []
    for index, line in enumerate(text.splitlines()):
        if index < docstring_end or not line.strip() or line.startswith("#"):
            continue
        match = _ENTRY.match(line)
        if match is None:
            problems.append(f"not `name  # reason`: {line!r}")
        elif len(match["reason"].split()) < 3:
            problems.append(f"a reason under three words: {line!r}")
        elif match["name"] in found:
            problems.append(f"entered twice: {match['name']}")
        else:
            found[match["name"]] = index
    return found, problems


def unneeded(text: str, scratch: Path) -> list[str]:
    """The entries of whitelist `text` that nothing needs: those whose name
    vulture does not report once their line is taken out.

    One run answers for every entry, with all their lines taken out at once.
    Vulture matches by name only and an entry is one bare name, entered once,
    so the other entries' lines cannot change what it says of this one. What
    is no entry (a second line for a name, `_.do_POST`) stays in, and still
    counts as a use of its name. A run per entry asked the same of vulture
    some thirty times.

    Over the tree the `__all__` test judges, gregoreo/ with every `__all__`
    blanked. On gregoreo/ as it is, a seam a module also lists in `__all__`
    would count as used there and its entry as needed by nothing, while the
    `__all__` test needs it.
    """
    copy(scratch, without_all)
    found, _ = entries(text)
    taken_out = set(found.values())
    rest = [line for n, line in enumerate(text.splitlines(keepends=True)) if n not in taken_out]
    (scratch / WHITELIST.name).write_text("".join(rest))
    names = reported(vulture("gregoreo/", WHITELIST.name, cwd=scratch))
    return [name for name in found if name not in names]


def test_vulture_finds_no_dead_code_in_gregoreo() -> None:
    report = vulture("gregoreo/", WHITELIST)
    findings = report.splitlines()
    assert not findings, f"{len(findings)} vulture findings:\n{report}"


def test_every_whitelist_entry_gives_its_reason() -> None:
    _, problems = entries(WHITELIST.read_text())
    assert not problems, "\n".join(problems)


def test_every_whitelist_entry_is_still_needed(tmp_path: Path) -> None:
    assert unneeded(WHITELIST.read_text(), tmp_path) == []


def test_an_entry_without_a_reason_or_entered_twice_is_a_problem() -> None:
    text = (
        '"""Docstring.\n\nwith prose: do_POST\n"""\n\n# a comment\ndo_POST\n'
        "do_HEAD  # read by name\ndo_HEAD  # read by name\ndo_GET  # x\n"
    )
    found, problems = entries(text)
    assert found == {"do_HEAD": 7}
    assert problems == [
        "not `name  # reason`: 'do_POST'",
        "entered twice: do_HEAD",
        "a reason under three words: 'do_GET  # x'",
    ]


def test_an_entry_nothing_needs_is_found(tmp_path: Path) -> None:
    # `do_POST` is a name the standard library reads, so vulture reports it
    # without an entry: needed. The other name is nowhere in gregoreo/.
    text = '"""Docstring."""\n\ndo_POST  # needed\ngregoreo_no_such_name  # needed by nothing\n'
    assert unneeded(text, tmp_path) == ["gregoreo_no_such_name"]


def test_vulture_scans_every_module_of_gregoreo() -> None:
    # Not vacuous: an empty gregoreo/, or a path vulture skips, reports
    # nothing too. Its verbose log names each file it reads.
    log = vulture("gregoreo/", WHITELIST, verbose=True)
    scanned = {
        Path(line.removeprefix("Scanning: ")).resolve()
        for line in log.splitlines()
        if line.startswith("Scanning: ")
    }
    modules = {path.resolve() for path in (ROOT / "gregoreo").rglob("*.py")}
    assert len(modules) > 50
    assert modules <= scanned


def test_a_dead_name_planted_in_gregoreo_is_reported(tmp_path: Path) -> None:
    # The gate's own command, on a copy of the tree with one dead function
    # more: the settings (confidence 60, the decorator ignored) must still
    # report it, or the gate's zero would say nothing.
    shutil.copytree(ROOT / "gregoreo", tmp_path / "gregoreo")
    shutil.copy(WHITELIST, tmp_path / WHITELIST.name)
    (tmp_path / "gregoreo" / "planted.py").write_text(
        "def gregoreo_planted_dead_name() -> int:\n    return 1\n"
    )
    report = vulture("gregoreo/", WHITELIST.name, cwd=tmp_path)
    assert reported(report) >= {"gregoreo_planted_dead_name"}


def copy(scratch: Path, rewrite: Callable[[str], str]) -> None:
    """gregoreo/'s modules copied into `scratch`, each rewritten."""
    for source in (ROOT / "gregoreo").rglob("*.py"):
        target = scratch / source.relative_to(ROOT)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(rewrite(source.read_text()))


def rewritten(scratch: Path, rewrite: Callable[[str], str]) -> str:
    """The gate's report over a copy of gregoreo/ with each module rewritten."""
    copy(scratch, rewrite)
    shutil.copy(WHITELIST, scratch / WHITELIST.name)
    return vulture("gregoreo/", WHITELIST.name, cwd=scratch)


def without_noqa(source: str) -> str:
    """`source` with every comment vulture reads as a noqa removed.

    Comments only, found by the tokenizer: a string that holds the same
    text is code, and is left as it is.
    """
    lines = source.splitlines(keepends=True)
    for token in tokenize.generate_tokens(io.StringIO(source).readline):
        if token.type == tokenize.COMMENT and re.search(r"# noqa", token.string, re.IGNORECASE):
            (row, start), (_, end) = token.start, token.end
            lines[row - 1] = lines[row - 1][:start] + lines[row - 1][end:]
    return "".join(lines)


def without_all(source: str) -> str:
    """`source` with every assignment to `__all__` blanked, line numbers kept."""
    lines = source.splitlines(keepends=True)
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Assign):
            targets = node.targets
        elif isinstance(node, ast.AnnAssign | ast.AugAssign):
            targets = [node.target]
        else:
            continue
        if any(isinstance(target, ast.Name) and target.id == "__all__" for target in targets):
            for index in range(node.lineno - 1, node.end_lineno or node.lineno):
                lines[index] = "\n"
    return "".join(lines)


def test_no_noqa_comment_hides_a_dead_name(tmp_path: Path) -> None:
    # vulture skips a finding on a line whose noqa comment is bare or names a
    # vulture code (or F401, F841): a dead name kept that way would have no
    # entry and no reason. With every such comment stripped from a copy of
    # gregoreo/, the gate must still find nothing.
    report = rewritten(tmp_path, without_noqa)
    assert not report, report


def test_stripping_noqa_leaves_strings_alone() -> None:
    source = 'NOTE = "see # noqa"\nx = 1  # NOQA: V107\n'
    assert without_noqa(source) == 'NOTE = "see # noqa"\nx = 1  \n'


def test_no_all_listing_hides_a_dead_name(tmp_path: Path) -> None:
    # vulture counts every name in a module's `__all__` as used, so a dead
    # name listed there needs no entry. With every `__all__` blanked in a
    # copy of gregoreo/, the gate must still find nothing.
    report = rewritten(tmp_path, without_all)
    assert not report, report


def test_blanking_all_keeps_the_rest_and_its_line_numbers() -> None:
    source = '__all__ = [\n    "a",\n]\n__all__ += ["b"]\nkeep: list[str] = []\n'
    assert without_all(source) == "\n\n\n\nkeep: list[str] = []\n"


def test_vulture_has_no_configuration_but_the_gates_command() -> None:
    # vulture reads a `[tool.vulture]` table from pyproject.toml in its
    # working directory (its only configuration file; `--config` names
    # another, and the gate passes none). `ignore_names` or `exclude` there
    # would hide dead names from the gate with no entry and no reason.
    tool = tomllib.loads((ROOT / "pyproject.toml").read_text()).get("tool", {})
    assert "vulture" not in tool, tool["vulture"]


def compose_gates() -> list[str]:
    """The lines of compose.yaml's `gates` service, its script's among them,
    without the comments."""
    text = (ROOT / "compose.yaml").read_text()
    gates = text[text.index("\n  gates:\n") : text.index("\n  dev:\n")]
    return [line.strip() for line in gates.splitlines() if not line.strip().startswith("#")]


def test_compose_gates_run_the_gate_command() -> None:
    text = (ROOT / "compose.yaml").read_text()
    assert GATE in compose_gates()
    runs = [line.strip() for line in text.splitlines() if "vulture" in line.split("#")[0]]
    assert runs == [GATE]


def test_the_ci_lint_job_runs_the_gate_command() -> None:
    ci = parse((ROOT / ".github" / "workflows" / "ci.yml").read_text())
    runs = [
        (name, step)
        for name, job in ci["jobs"].items()
        for step in job["steps"]
        if "vulture" in step.get("run", "")
    ]
    assert runs == [("lint", {"name": "Vulture", "run": GATE})]
    assert "if" not in ci["jobs"]["lint"]
    assert "continue-on-error" not in ci["jobs"]["lint"]


def hiding_aliases(root: Path) -> list[str]:
    """`path:line: name as alias` for every import alias under `root` that
    keeps a name used for vulture: one that repeats its name anywhere, and
    any alias in a package's `__init__.py`.

    vulture counts an aliased import's original name as used. `from m import
    x as x` keeps a dead `x` in m with no entry; in an `__init__.py`, where
    vulture reports no unused import, `from m import x as y` with `"y"` in
    `__all__` does the same, and the `__all__`-blanked copy cannot see it.
    ruff's PLC0414 refuses the first form only outside `__init__.py`, and a
    noqa or a per-file ignore silences it; this holds every module, whatever
    ruff's configuration."""
    return [
        f"{path.relative_to(root)}:{node.lineno}: {alias.name} as {alias.asname}"
        for path in sorted(root.rglob("*.py"))
        for node in ast.walk(ast.parse(path.read_text()))
        if isinstance(node, ast.Import | ast.ImportFrom)
        for alias in node.names
        if alias.asname is not None and (alias.asname == alias.name or path.name == "__init__.py")
    ]


def test_no_import_alias_hides_a_name_in_gregoreo(tmp_path: Path) -> None:
    tree = ROOT / "gregoreo"
    found = hiding_aliases(tree)
    assert found == [], "\n".join(found)
    # Not vacuous: the tree searched is gregoreo/, subpackages included. The
    # same search over a copy of it, with one alias planted in a real
    # subpackage's `__init__.py`, finds that alias and nothing else.
    shutil.copytree(tree, tmp_path / "copy")
    planted = tmp_path / "copy" / "facts" / "domain" / "__init__.py"
    planted.write_text(planted.read_text() + "from m import zz_dead as zz_dead\n")
    line = planted.read_text().count("\n")
    assert hiding_aliases(tmp_path / "copy") == [
        f"facts/domain/__init__.py:{line}: zz_dead as zz_dead"
    ]


def test_an_alias_that_hides_a_name_is_found(tmp_path: Path) -> None:
    # In a subpackage, as `from` imports, and one inside a function: a
    # search of the top-level directory, of `import` statements, or of a
    # module's top-level statements only would miss them. A renaming alias
    # in an ordinary module hides nothing (the gate reports its unused
    # import).
    (tmp_path / "sub").mkdir()
    (tmp_path / "sub" / "__init__.py").write_text(
        "from m import x as x\nfrom m import zz_dead as zz_other\n"
    )
    (tmp_path / "sub" / "plain.py").write_text(
        "from m import y as y\nimport os.path as osp\n\n\ndef f() -> None:\n    from m import z as z\n"
    )
    assert hiding_aliases(tmp_path) == [
        "sub/__init__.py:1: x as x",
        "sub/__init__.py:2: zz_dead as zz_other",
        "sub/plain.py:1: y as y",
        "sub/plain.py:6: z as z",
    ]
