"""The dead-code gate: vulture over gregoreo/ finds nothing.

vulture runs as the gates run it (compose.yaml, the CI lint job):

    vulture gregoreo/ vulture_whitelist.py --min-confidence 60 --ignore-decorators @override

A name vulture reports is removed, wired, or kept on purpose. Kept on purpose
means an entry in the whitelist, under one of the groups ADR 0069 names (a
name the standard library reads by name, such as `do_POST` or
`daemon_threads`, or a test seam, among others). The entry is the only way:
a `# noqa` comment, which vulture honours on a definition's line, and a
`[tool.vulture]` table in pyproject.toml, which it reads from its working
directory, would each keep a dead name with no reason, so both are refused.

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

An entry without a reason fails, and so does one nothing needs: with that one
line taken out, vulture must report its name. Otherwise a seam that was
removed would leave its entry behind, keeping any new dead code of the same
name out of sight.
"""

import ast
import re
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
WHITELIST = ROOT / "vulture_whitelist.py"
SETTINGS = ("--min-confidence", "60", "--ignore-decorators", "@override")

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
    """The entries of whitelist `text` that nothing needs.

    For each entry, vulture runs over gregoreo/ with that one line taken out;
    an entry whose name it then does not report is not needed.
    """
    lines = text.splitlines(keepends=True)
    found, _ = entries(text)
    result = []
    for name, index in found.items():
        without = scratch / f"without_{name}.py"
        without.write_text("".join(lines[:index] + lines[index + 1 :]))
        if name not in reported(vulture("gregoreo/", without)):
            result.append(name)
    return result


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


def test_no_noqa_comment_hides_a_dead_name(tmp_path: Path) -> None:
    # vulture skips a finding on a line with a bare `# noqa` (or one naming a
    # vulture code, or F401/F841): a dead name kept that way would have no
    # entry and no reason. With every `# noqa` in a copy of gregoreo/
    # stripped, the gate must still find nothing.
    for source in (ROOT / "gregoreo").rglob("*.py"):
        copy = tmp_path / source.relative_to(ROOT)
        copy.parent.mkdir(parents=True, exist_ok=True)
        copy.write_text(re.sub(r"# noqa.*", "", source.read_text(), flags=re.IGNORECASE))
    shutil.copy(WHITELIST, tmp_path / WHITELIST.name)
    report = vulture("gregoreo/", WHITELIST.name, cwd=tmp_path)
    assert not report, report


def test_vulture_has_no_configuration_but_the_gates_command() -> None:
    # vulture reads a `[tool.vulture]` table from pyproject.toml in its
    # working directory (its only configuration file; `--config` names
    # another, and the gate passes none). `ignore_names` or `exclude` there
    # would hide dead names from the gate with no entry and no reason.
    tool = tomllib.loads((ROOT / "pyproject.toml").read_text()).get("tool", {})
    assert "vulture" not in tool, tool["vulture"]
