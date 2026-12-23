"""The command that lists the test files a change touches (tools/affected_tests.py).

It is a help while working, never a gate. Its one promise is the direction of its
mistakes: it may name a test file the change does not touch, and never leaves out
one that imports what changed. So whatever no import explains selects every test
file.

The dev image has no git, and the command asks git for the change. Options were a
skip where git is missing (the gates would never run these tests), a parameter that
takes a git to ask (public only for the tests' sake), or a stand-in `git` first on
the PATH of the real program (this). It knows the three questions below and refuses
any other, so the program is run whole, and the questions are pinned with it. What
real git answers to them is written at each.
"""

import json
import os
import re
import subprocess
import sys
from collections.abc import Iterable, Mapping
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent


def affected(changed: Iterable[str], root: Path) -> list[str]:
    # Imported at the call: a command that cannot be imported fails each test
    # here by its name, instead of stopping the collection of the whole suite.
    from tools.affected_tests import affected as named

    return named(changed, root)


def write(root: Path, files: Mapping[str, str | bytes]) -> None:
    for name, content in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content.encode() if isinstance(content, str) else content)


# Every tree below has a test file that imports nothing of it, so an answer that
# names every test file is never mistaken for the right one.
BYSTANDER = {"tests/test_bystander.py": "import json\n"}


@pytest.mark.parametrize(
    "source",
    [
        "import pkg.mod\n",
        "import json, pkg.mod as m\n",
        "from pkg.mod import name\n",
        "from pkg.mod import *\n",
        "from pkg import mod\n",
        "from pkg import (\n    modest,\n    mod as m,\n)\n",
        "def test_it():\n    from pkg import mod\n",
        "class TestIt:\n    def test_it(self):\n        import pkg.mod\n",
        "from typing import TYPE_CHECKING\n\nif TYPE_CHECKING:\n    from pkg.mod import name\n",
        "try:\n    import absent\nexcept ImportError:\n    import pkg.mod\n",
    ],
)
def test_a_test_file_that_imports_the_changed_module_is_named(source: str, tmp_path: Path) -> None:
    write(
        tmp_path,
        {
            "pkg/__init__.py": "",
            "pkg/mod.py": "name = 1\n",
            "pkg/modest.py": "",
            "tests/test_a.py": source,
            # A module beside it, whose name begins the same.
            "tests/test_beside.py": "import pkg.modest\nfrom pkg import modest\n",
            **BYSTANDER,
        },
    )
    assert affected(["pkg/mod.py"], tmp_path) == ["tests/test_a.py"]


@pytest.mark.parametrize(
    "between",
    [
        pytest.param(
            {
                "pkg/user.py": "import pkg.second\n",
                "pkg/second.py": "from pkg import third\n",
                "pkg/third.py": "from pkg.mod import name\n",
            },
            id="several modules",
        ),
        pytest.param({"pkg/user.py": "from . import mod\n"}, id="from . import module"),
        pytest.param({"pkg/user.py": "from .mod import name\n"}, id="from .module import name"),
        pytest.param(
            {
                "pkg/user.py": "import pkg.sub.deep\n",
                "pkg/sub/__init__.py": "",
                "pkg/sub/deep.py": "from ..mod import name\n",
            },
            id="from ..module import name",
        ),
        # In an `__init__.py` one dot is the package itself, not its parent.
        pytest.param(
            {
                "pkg/user.py": "from pkg.sub import name\n",
                "pkg/sub/__init__.py": "from .inner import name\n",
                "pkg/sub/inner.py": "from pkg.mod import name\n",
            },
            id="a relative re-export",
        ),
        pytest.param(
            {
                "pkg/user.py": "from pkg.sub import name\n",
                "pkg/sub/__init__.py": "from pkg.mod import name\n",
            },
            id="a re-export",
        ),
        # `import pkg.sub.leaf` runs `pkg/sub/__init__.py` first.
        pytest.param(
            {
                "pkg/user.py": "import pkg.sub.leaf\n",
                "pkg/sub/__init__.py": "import pkg.mod\n",
                "pkg/sub/leaf.py": "",
            },
            id="the package of an imported module",
        ),
        pytest.param(
            {
                "pkg/user.py": "import pkg.second\n",
                "pkg/second.py": "import pkg.user\nimport pkg.mod\n",
            },
            id="a cycle",
        ),
    ],
)
def test_a_change_is_followed_through_what_imports_it(
    between: dict[str, str], tmp_path: Path
) -> None:
    write(
        tmp_path,
        {
            "pkg/__init__.py": "",
            "pkg/mod.py": "name = 1\n",
            **between,
            "tests/test_a.py": "import pkg.user\n",
            **BYSTANDER,
        },
    )
    assert affected(["pkg/mod.py"], tmp_path) == ["tests/test_a.py"]


def test_a_changed_package_init_touches_whoever_imports_a_module_below_it(tmp_path: Path) -> None:
    write(
        tmp_path,
        {
            "pkg/__init__.py": "",
            "pkg/sub/__init__.py": "",
            "pkg/sub/mod.py": "",
            "tests/test_a.py": "from pkg.sub.mod import name\n",
            **BYSTANDER,
        },
    )
    assert affected(["pkg/__init__.py"], tmp_path) == ["tests/test_a.py"]


def test_a_changed_helper_touches_the_tests_that_import_it(tmp_path: Path) -> None:
    # tests/ has no `__init__.py`, here as in the repository.
    write(
        tmp_path,
        {
            "tests/helper.py": "",
            "tests/test_a.py": "from tests.helper import name\n",
            "tests/deep/test_b.py": "from tests import helper\n",
            **BYSTANDER,
        },
    )
    assert affected(["tests/helper.py"], tmp_path) == ["tests/deep/test_b.py", "tests/test_a.py"]


def test_a_changed_test_file_touches_itself_and_whoever_imports_it(tmp_path: Path) -> None:
    write(
        tmp_path,
        {
            "tests/test_a.py": "",
            "tests/test_b.py": "from tests.test_a import name\n",
            **BYSTANDER,
        },
    )
    assert affected(["tests/test_a.py"], tmp_path) == ["tests/test_a.py", "tests/test_b.py"]
    assert affected(["tests/test_b.py"], tmp_path) == ["tests/test_b.py"]


@pytest.mark.parametrize("source", ["from pkg import gone\n", "from pkg.gone import name\n"])
def test_a_deleted_module_touches_what_still_names_it(source: str, tmp_path: Path) -> None:
    write(tmp_path, {"pkg/__init__.py": "", "tests/test_a.py": source, **BYSTANDER})
    assert affected(["pkg/gone.py"], tmp_path) == ["tests/test_a.py"]


def test_a_deleted_test_file_is_not_named_itself(tmp_path: Path) -> None:
    # pytest refuses a path that does not exist, and would run none of the others.
    write(tmp_path, {"tests/test_a.py": "from tests.test_gone import name\n", **BYSTANDER})
    assert affected(["tests/test_gone.py"], tmp_path) == ["tests/test_a.py"]


# A tree where one change is explained by an import (`pkg/mod.py`), for the
# changes that are not. EVERY is what they select: the test files, and neither
# the helper nor the conftest beside them.
TREE = {
    "pkg/__init__.py": "",
    "pkg/mod.py": "",
    "pkg/new.py": "",
    "pkg/alone.py": "import pkg.used_alone\n",
    "pkg/used_alone.py": "",
    "tests/conftest.py": "",
    "tests/helper.py": "",
    "tests/test_a.py": "import pkg.mod\n",
    "tests/deep/conftest.py": "",
    "tests/deep/test_b.py": "",
    "tests/deep/deeper/test_c.py": "",
    **BYSTANDER,
}
EVERY = [
    "tests/deep/deeper/test_c.py",
    "tests/deep/test_b.py",
    "tests/test_a.py",
    "tests/test_bystander.py",
]


@pytest.mark.parametrize(
    "unexplained",
    [
        pytest.param("pkg/new.py", id="a new module nobody imports yet"),
        pytest.param("pkg/used_alone.py", id="a module only an unused one imports"),
        pytest.param("pkg/gone.py", id="a deleted module nobody names"),
        "compose.yaml",
        "docs/development.md",
        "tests/fixtures/example.json",
        pytest.param("pkg/mod.css", id="a stylesheet named as an imported module"),
    ],
)
def test_what_no_import_explains_touches_every_test_file(unexplained: str, tmp_path: Path) -> None:
    write(tmp_path, TREE)
    assert affected([unexplained], tmp_path) == EVERY
    # Nor does an explained change beside it narrow the answer.
    assert affected(["pkg/mod.py", unexplained], tmp_path) == EVERY


def test_a_changed_conftest_touches_every_test_below_its_directory(tmp_path: Path) -> None:
    write(tmp_path, TREE)
    below = ["tests/deep/deeper/test_c.py", "tests/deep/test_b.py"]
    assert affected(["tests/deep/conftest.py"], tmp_path) == below
    assert affected(["tests/conftest.py"], tmp_path) == EVERY
    (tmp_path / "tests/deep/conftest.py").unlink()  # deleted is changed too
    assert affected(["tests/deep/conftest.py"], tmp_path) == below


def test_what_a_conftest_imports_touches_every_test_below_it(tmp_path: Path) -> None:
    # No test file names the conftest: pytest loads it for them.
    write(tmp_path, {**TREE, "tests/deep/conftest.py": "from pkg import new\n"})
    assert affected(["pkg/new.py"], tmp_path) == [
        "tests/deep/deeper/test_c.py",
        "tests/deep/test_b.py",
    ]


@pytest.mark.parametrize(
    "broken", [pytest.param(b"def (\n", id="syntax"), pytest.param(b"# \xff\n", id="not UTF-8")]
)
@pytest.mark.parametrize(
    "where",
    [
        pytest.param("pkg/mod.py", id="the changed file"),
        pytest.param("pkg/new.py", id="another file"),
    ],
)
def test_a_file_that_does_not_parse_touches_every_test_file(
    where: str, broken: bytes, tmp_path: Path
) -> None:
    # What it imports is unknown, so any test may reach the change through it.
    write(tmp_path, {**TREE, where: broken})
    assert affected(["pkg/mod.py"], tmp_path) == EVERY


def test_a_hidden_directory_is_not_part_of_the_tree(tmp_path: Path) -> None:
    # `.venv` and `.worktrees` stand in a checkout's root: other people's files,
    # some of them broken on purpose, would make every answer the whole suite.
    write(tmp_path, {**TREE, ".venv/lib/broken.py": "def (\n"})
    assert affected(["pkg/mod.py"], tmp_path) == ["tests/test_a.py"]


def test_the_answer_is_sorted_and_names_each_file_once(tmp_path: Path) -> None:
    write(
        tmp_path,
        {
            "pkg/__init__.py": "",
            "pkg/one.py": "",
            "pkg/two.py": "",
            "tests/test_c.py": "import pkg.one\nimport pkg.two\n",
            "tests/test_b.py": "import pkg.two\n",
            "tests/test_a.py": "import pkg.one\n",
            **BYSTANDER,
        },
    )
    # An iterator: what can be read once is read once.
    changed = iter(["pkg/two.py", "tests/test_c.py", "pkg/one.py", "pkg/two.py"])
    assert affected(changed, tmp_path) == ["tests/test_a.py", "tests/test_b.py", "tests/test_c.py"]


def test_nothing_changed_touches_nothing(tmp_path: Path) -> None:
    write(tmp_path, TREE)
    assert affected([], tmp_path) == []


def test_the_repository_itself() -> None:
    every = {str(path.relative_to(ROOT)) for path in (ROOT / "tests").rglob("test_*.py")}
    importing = re.compile(r"^\s*(from|import)\s.*\bcolumn_codec\b", re.MULTILINE)
    importers = {name for name in every if importing.search((ROOT / name).read_text("utf-8"))}
    assert "tests/test_column_codec.py" in importers  # the search finds something
    named = set(affected(["gregoreo/facts/infrastructure/column_codec.py"], ROOT))
    assert importers <= named
    assert named < every


# What git is asked, and what it answers. `-z` ends each path with a
# NUL and quotes none; without it a path that is not ASCII comes in quotes, escaped.
MERGE_BASE = "merge-base {} HEAD"  # the commit's id, a newline
# Every tracked file that differs between that commit and the working tree, so
# committed and uncommitted changes alike. `--no-renames`: a renamed file is one
# deleted and one added; by default git names only the new one.
DIFF = "diff --name-only --no-renames -z {}"
UNTRACKED = "ls-files --others --exclude-standard -z"

type Answer = tuple[int, str, str]  # exit status, stdout, stderr


def program(
    tmp_path: Path, answers: Mapping[str, Answer], *arguments: str
) -> subprocess.CompletedProcess[str]:
    """The program run in `tmp_path`/tree, with a `git` that knows only `answers`."""
    binaries = tmp_path / "bin"
    binaries.mkdir()
    git = binaries / "git"
    git.write_text(
        f"#!{sys.executable}\n"
        "import json, sys\n"
        f"answers = json.loads({json.dumps(answers)!r})\n"
        "asked = ' '.join(sys.argv[1:])\n"
        "unknown = [129, '', f'the stand-in git does not know: {asked}']\n"
        "status, out, err = answers.get(asked, unknown)\n"
        "sys.stdout.write(out)\n"
        "sys.stderr.write(err)\n"
        "sys.exit(status)\n",
        encoding="utf-8",
    )
    git.chmod(0o755)
    return subprocess.run(
        [sys.executable, "-m", "tools.affected_tests", *arguments],
        cwd=tmp_path / "tree",
        # The stand-in alone on the PATH: a host's real git is never asked.
        env={**os.environ, "PATH": str(binaries), "PYTHONPATH": str(ROOT)},
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )


@pytest.mark.parametrize(
    ("arguments", "base"),
    [
        pytest.param([], "origin/master", id="the default base"),
        pytest.param(["HEAD~3"], "HEAD~3", id="a base given"),
    ],
)
def test_the_program_names_what_changed_since_the_merge_base(
    arguments: list[str], base: str, tmp_path: Path
) -> None:
    write(
        tmp_path / "tree",
        {
            "pkg/__init__.py": "",
            "pkg/tracked.py": "",
            "pkg/untracked.py": "",
            "pkg/new_name.py": "",
            "tests/test_tracked.py": "import pkg.tracked\n",
            "tests/test_untracked.py": "import pkg.untracked\n",
            "tests/test_old_name.py": "import pkg.old_name\n",
            "tests/test_new_name.py": "import pkg.new_name\n",
            "tests/test_żółw.py": "",
            **BYSTANDER,
        },
    )
    answers = {
        MERGE_BASE.format(base): (0, "5f3c1e\n", ""),
        DIFF.format("5f3c1e"): (
            0,
            "pkg/new_name.py\0pkg/old_name.py\0pkg/tracked.py\0tests/test_żółw.py\0",
            "",
        ),
        UNTRACKED: (0, "pkg/untracked.py\0", ""),
    }
    ran = program(tmp_path, answers, *arguments)
    assert (ran.returncode, ran.stderr) == (0, "")
    assert ran.stdout == (
        "tests/test_new_name.py\n"
        "tests/test_old_name.py\n"
        "tests/test_tracked.py\n"
        "tests/test_untracked.py\n"
        "tests/test_żółw.py\n"
    )


def test_the_program_prints_nothing_when_nothing_changed(tmp_path: Path) -> None:
    write(tmp_path / "tree", TREE)
    answers = {
        MERGE_BASE.format("origin/master"): (0, "5f3c1e\n", ""),
        DIFF.format("5f3c1e"): (0, "", ""),
        UNTRACKED: (0, "", ""),
    }
    ran = program(tmp_path, answers)
    assert (ran.returncode, ran.stdout, ran.stderr) == (0, "", "")


@pytest.mark.parametrize(
    ("failing", "said"),
    [
        pytest.param(
            {MERGE_BASE.format("nowhere"): (128, "", "fatal: Not a valid object name nowhere\n")},
            "fatal: Not a valid object name nowhere",
            id="an unknown base",
        ),
        # Two histories with no commit in common: git exits 1 and says nothing,
        # so the program has to.
        pytest.param({MERGE_BASE.format("nowhere"): (1, "", "")}, "nowhere", id="no merge base"),
        pytest.param(
            {DIFF.format("5f3c1e"): (128, "", "fatal: unable to read tree\n")},
            "fatal: unable to read tree",
            id="no diff",
        ),
        pytest.param(
            {UNTRACKED: (128, "", "fatal: index file corrupt\n")},
            "fatal: index file corrupt",
            id="no list of untracked files",
        ),
    ],
)
def test_the_program_fails_when_git_does(
    failing: dict[str, Answer], said: str, tmp_path: Path
) -> None:
    # An empty list with status 0 would read as "nothing to run".
    write(tmp_path / "tree", TREE)
    answers = {
        MERGE_BASE.format("nowhere"): (0, "5f3c1e\n", ""),
        DIFF.format("5f3c1e"): (0, "pkg/mod.py\0", ""),
        UNTRACKED: (0, "", ""),
        **failing,
    }
    ran = program(tmp_path, answers, "nowhere")
    assert ran.returncode != 0
    assert ran.stdout == ""
    assert said in ran.stderr
    assert "Traceback" not in ran.stderr
