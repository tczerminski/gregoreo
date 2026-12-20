"""The nightly's selection: which functions of gregoreo/ a change touched, as
mutmut names their mutants (tools/changed_functions.py).

The contract, two ways in:

- `changed_functions(old, new) -> list[str]`: `old` and `new` map a path
  (relative to the repository's root, with `/`) to the text of that file in
  the base tree and in the head tree. It returns, sorted and each once, the
  mutmut name glob of every function of `new` whose code is not the same in
  `old`, or which `old` lacks.
- `python tools/changed_functions.py <base> <head>`: the same over two git
  revisions, read with `git ls-tree`, `git show` or `git diff --name-only`
  (the subset tests/fake_git.py answers), one glob a line on stdout and
  nothing else; a non-zero exit when git fails or a head file does not
  parse.

What counts, as mutmut 3.10.0 reads a file (its source,
`mutation/file_mutation.py`, `OuterFunctionProvider` and
`combine_mutations_to_source`): only Python files under `gregoreo/` (its
`source_paths`); a function is a `def` or `async def` at a module's top
level, or one directly in the body of a class at the top level. A function
nested in either, a lambda or a class inside one, is part of it: mutmut
gives its mutants the outer function's name. A method of a class nested in
a class is no function mutmut mutates, nor is a `def` under a module-level
`if`, so a change there selects nothing; the command line names each such
change on stderr as not mutable, the night's blind spot. Code, not text: a
change to a
docstring (the function's or one nested in it), a comment or the layout is
no change; a change to a decorator, the signature or the body is. A deleted
function, or a deleted file, has no mutant to run.

The names (mutmut's `utils/format_utils.py`, `make_mutant_key` and
`get_mutant_name`): the module's dotted path, `.__init__` dropped, then
`x_<function>` or `xǁ<Class>ǁ<method>`, then `__mutmut_<n>`; so a function's
glob is `<module>.x_<function>__mutmut_*`. The `__mutmut_` keeps a glob from
reaching another function whose name starts with this one's.
"""

import fnmatch
import os
import re
import subprocess
import sys
from collections.abc import Mapping
from pathlib import Path

import pytest

from tests import fake_git

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "tools" / "changed_functions.py"

M = "gregoreo/facts/m.py"


def changed(old: Mapping[str, str], new: Mapping[str, str]) -> list[str]:
    from tools.changed_functions import changed_functions

    return changed_functions(old, new)


def one(before: str, after: str) -> list[str]:
    """The globs a change of `M` from `before` to `after` selects."""
    return changed({M: before}, {M: after})


# --- what changed ----------------------------------------------------------


def test_a_changed_function_is_selected_by_its_mutants_name() -> None:
    assert one("def f():\n    return 1\n", "def f():\n    return 2\n") == [
        "gregoreo.facts.m.x_f__mutmut_*"
    ]


def test_a_changed_method_is_named_with_its_class() -> None:
    before = "class C:\n    def f(self):\n        return 1\n"
    after = "class C:\n    def f(self):\n        return 2\n"
    assert one(before, after) == ["gregoreo.facts.m.xǁCǁf__mutmut_*"]


def test_a_changed_constructor_keeps_its_dunder_name() -> None:
    before = "class Check:\n    def __init__(self, t):\n        self.t = t\n"
    after = "class Check:\n    def __init__(self, t):\n        self.t = float(t)\n"
    assert one(before, after) == ["gregoreo.facts.m.xǁCheckǁ__init____mutmut_*"]


def test_an_async_function_is_a_function() -> None:
    assert one("async def f():\n    return 1\n", "async def f():\n    return 2\n") == [
        "gregoreo.facts.m.x_f__mutmut_*"
    ]


def test_a_static_or_class_method_is_a_method() -> None:
    before = "class C:\n    @staticmethod\n    def f():\n        return 1\n"
    after = "class C:\n    @staticmethod\n    def f():\n        return 2\n"
    assert one(before, after) == ["gregoreo.facts.m.xǁCǁf__mutmut_*"]


def test_a_change_in_a_closure_selects_the_function_around_it() -> None:
    before = "def f():\n    def g():\n        return 1\n    return g\n"
    after = "def f():\n    def g():\n        return 2\n    return g\n"
    assert one(before, after) == ["gregoreo.facts.m.x_f__mutmut_*"]


def test_a_change_in_a_closure_of_a_method_selects_the_method() -> None:
    before = (
        "class C:\n    def f(self):\n        def g():\n            return 1\n        return g\n"
    )
    after = "class C:\n    def f(self):\n        def g():\n            return 2\n        return g\n"
    assert one(before, after) == ["gregoreo.facts.m.xǁCǁf__mutmut_*"]


def test_a_change_in_a_class_inside_a_function_selects_the_function() -> None:
    before = (
        "def f():\n    class P(float):\n        def g(self):\n            return 1\n    return P\n"
    )
    after = (
        "def f():\n    class P(float):\n        def g(self):\n            return 2\n    return P\n"
    )
    assert one(before, after) == ["gregoreo.facts.m.x_f__mutmut_*"]


def test_a_method_of_a_nested_class_is_no_function_mutmut_mutates() -> None:
    before = "class C:\n    class State:\n        def f(self):\n            return 1\n"
    after = "class C:\n    class State:\n        def f(self):\n            return 2\n"
    assert one(before, after) == []


def test_a_function_under_a_module_level_if_is_no_function_mutmut_mutates() -> None:
    before = "import sys\nif sys.platform:\n    def f():\n        return 1\n"
    after = "import sys\nif sys.platform:\n    def f():\n        return 2\n"
    assert one(before, after) == []


def test_a_changed_decorator_changes_the_function() -> None:
    before = "import functools\n\ndef f():\n    return 1\n"
    after = "import functools\n\n@functools.cache\ndef f():\n    return 1\n"
    assert one(before, after) == ["gregoreo.facts.m.x_f__mutmut_*"]


def test_a_changed_signature_changes_the_function() -> None:
    assert one("def f(a=1):\n    return a\n", "def f(a=2):\n    return a\n") == [
        "gregoreo.facts.m.x_f__mutmut_*"
    ]


def test_only_the_changed_functions_of_a_file_are_selected() -> None:
    before = "def f():\n    return 1\n\ndef g():\n    return 1\n\nclass C:\n    def h(self):\n        return 1\n"
    after = "def f():\n    return 1\n\ndef g():\n    return 2\n\nclass C:\n    def h(self):\n        return 2\n"
    assert one(before, after) == [
        "gregoreo.facts.m.x_g__mutmut_*",
        "gregoreo.facts.m.xǁCǁh__mutmut_*",
    ]


def test_the_globs_are_sorted_and_each_appears_once() -> None:
    old = {"gregoreo/b.py": "def z():\n    return 1\n", "gregoreo/a.py": "def y():\n    return 1\n"}
    new = {
        "gregoreo/b.py": "def z():\n    return 2\n\ndef a():\n    return 1\n",
        "gregoreo/a.py": "def y():\n    return 2\n",
    }
    result = changed(old, new)
    assert result == sorted(result)
    assert sorted(result) == sorted(set(result))
    assert set(result) == {
        "gregoreo.a.x_y__mutmut_*",
        "gregoreo.b.x_z__mutmut_*",
        "gregoreo.b.x_a__mutmut_*",
    }


# --- what is not a change --------------------------------------------------


def test_a_docstring_alone_is_no_change() -> None:
    before = 'def f():\n    """Old words."""\n    return 1\n'
    after = 'def f():\n    """New words,\n    on two lines."""\n    return 1\n'
    assert one(before, after) == []


def test_a_docstring_added_or_removed_is_no_change() -> None:
    assert one("def f():\n    return 1\n", 'def f():\n    """Says why."""\n    return 1\n') == []
    assert one('def f():\n    """Says why."""\n    return 1\n', "def f():\n    return 1\n") == []


def test_a_function_of_a_docstring_only_is_unchanged_by_it() -> None:
    assert one('def f():\n    """Old."""\n', 'def f():\n    """New."""\n') == []


def test_the_docstring_of_a_closure_or_a_class_inside_is_no_change() -> None:
    before = 'def f():\n    def g():\n        """Old."""\n        return 1\n    class P:\n        """Old."""\n    return g, P\n'
    after = 'def f():\n    def g():\n        """New."""\n        return 1\n    class P:\n        """New."""\n    return g, P\n'
    assert one(before, after) == []


def test_a_method_docstring_alone_is_no_change() -> None:
    before = 'class C:\n    def f(self):\n        """Old."""\n        return 1\n'
    after = 'class C:\n    def f(self):\n        """New."""\n        return 1\n'
    assert one(before, after) == []


def test_a_comment_or_the_layout_alone_is_no_change() -> None:
    before = "def f(a, b):\n    return a + b\n"
    after = "def f(\n    a,\n    b,\n):\n    # Adds.\n    return (a\n            + b)  # the sum\n"
    assert one(before, after) == []


def test_a_function_moved_within_its_file_is_no_change() -> None:
    before = "def f():\n    return 1\n\ndef g():\n    return 2\n"
    after = "def g():\n    return 2\n\ndef f():\n    return 1\n"
    assert one(before, after) == []


def test_a_change_outside_every_function_selects_nothing() -> None:
    before = (
        'X = 1\n\nclass C:\n    """A class."""\n    n = 1\n\n    def f(self):\n        return X\n'
    )
    after = 'X = 2\n\nclass C(int):\n    """Another."""\n    n = 2\n\n    def f(self):\n        return X\n'
    assert one(before, after) == []


def test_a_string_that_is_no_docstring_is_code() -> None:
    # Only a body's first statement is its docstring.
    before = 'def f():\n    x = 1\n    "a"\n    return x\n'
    after = 'def f():\n    x = 1\n    "b"\n    return x\n'
    assert one(before, after) == ["gregoreo.facts.m.x_f__mutmut_*"]


def test_a_docstring_replaced_by_code_is_a_change() -> None:
    assert one('def f():\n    """Says."""\n', "def f():\n    return 1\n") == [
        "gregoreo.facts.m.x_f__mutmut_*"
    ]


# --- added, deleted, renamed, moved ---------------------------------------


def test_an_added_function_is_selected() -> None:
    assert one(
        "def f():\n    return 1\n", "def f():\n    return 1\n\ndef g():\n    return 1\n"
    ) == ["gregoreo.facts.m.x_g__mutmut_*"]


def test_an_added_class_selects_each_of_its_methods() -> None:
    after = (
        "class C:\n    def f(self):\n        return 1\n\n    async def g(self):\n        return 1\n"
    )
    assert one("", after) == [
        "gregoreo.facts.m.xǁCǁf__mutmut_*",
        "gregoreo.facts.m.xǁCǁg__mutmut_*",
    ]


def test_an_added_class_without_methods_selects_nothing() -> None:
    assert one("", "class C:\n    n = 1\n") == []


def test_a_deleted_function_selects_nothing() -> None:
    assert (
        one("def f():\n    return 1\n\ndef g():\n    return 1\n", "def f():\n    return 1\n") == []
    )


def test_a_deleted_file_selects_nothing() -> None:
    assert changed({M: "def f():\n    return 1\n"}, {}) == []


def test_an_added_file_selects_its_functions() -> None:
    assert changed(
        {}, {M: "def f():\n    return 1\n\nclass C:\n    def g(self):\n        return 1\n"}
    ) == [
        "gregoreo.facts.m.x_f__mutmut_*",
        "gregoreo.facts.m.xǁCǁg__mutmut_*",
    ]


def test_a_renamed_function_is_selected_by_its_new_name_only() -> None:
    assert one("def f():\n    return 1\n", "def g():\n    return 1\n") == [
        "gregoreo.facts.m.x_g__mutmut_*"
    ]


def test_a_renamed_class_selects_its_methods_by_the_new_name() -> None:
    before = "class C:\n    def f(self):\n        return 1\n"
    after = "class D:\n    def f(self):\n        return 1\n"
    assert one(before, after) == ["gregoreo.facts.m.xǁDǁf__mutmut_*"]


def test_a_function_moved_to_another_file_is_selected_there() -> None:
    old = {M: "def f():\n    return 1\n", "gregoreo/n.py": ""}
    new = {M: "", "gregoreo/n.py": "def f():\n    return 1\n"}
    assert changed(old, new) == ["gregoreo.n.x_f__mutmut_*"]


# --- which files -----------------------------------------------------------


def test_a_package_init_is_named_by_the_package() -> None:
    old = {"gregoreo/ingest/__init__.py": "def open_store():\n    return 1\n"}
    new = {"gregoreo/ingest/__init__.py": "def open_store():\n    return 2\n"}
    assert changed(old, new) == ["gregoreo.ingest.x_open_store__mutmut_*"]


@pytest.mark.parametrize(
    "path",
    [
        "gregoreo/facts/docs/checks.md",
        "gregoreo/query/page.js",
        "gregoreo/facts/m.pyi",
        "tests/test_checks.py",
        "bench/report.py",
        "tools/changed_functions.py",
        "setup.py",
    ],
)
def test_only_python_files_under_gregoreo_count(path: str) -> None:
    assert changed({path: "def f():\n    return 1\n"}, {path: "def f():\n    return 2\n"}) == []


def test_a_head_file_that_does_not_parse_is_refused_naming_it() -> None:
    with pytest.raises(SyntaxError) as raised:
        one("def f():\n    return 1\n", "def f(:\n    return 2\n")
    assert raised.value.filename == M


def test_a_base_file_that_does_not_parse_counts_as_absent() -> None:
    # The base tree is history; the head's functions are then all new.
    assert one("def f(:\n", "def f():\n    return 1\n\ndef g():\n    return 1\n") == [
        "gregoreo.facts.m.x_f__mutmut_*",
        "gregoreo.facts.m.x_g__mutmut_*",
    ]


def test_a_glob_reaches_its_function_and_no_other() -> None:
    before = "def f():\n    return 1\n\ndef f_g():\n    return 1\n"
    after = "def f():\n    return 2\n\ndef f_g():\n    return 1\n"
    [glob] = one(before, after)
    assert fnmatch.fnmatchcase("gregoreo.facts.m.x_f__mutmut_12", glob)
    assert not fnmatch.fnmatchcase("gregoreo.facts.m.x_f_g__mutmut_1", glob)
    assert not fnmatch.fnmatchcase("gregoreo.facts.m.xǁCǁf__mutmut_1", glob)


def test_the_branchs_own_change_selects_its_three_functions() -> None:
    # The shape of this branch's code change: the threshold held as a float
    # in Check.__init__ and read from it in Check.definition, and a new
    # refusal in load_config; the docstring and comment edits elsewhere
    # select nothing.
    check = "gregoreo/facts/domain/checks/check.py"
    config = "gregoreo/ingest/application/config.py"
    ha = "gregoreo/facts/domain/ha.py"
    old = {
        check: (
            "class Check:\n"
            "    def __init__(self, t):\n        self.threshold = t\n\n"
            "    def definition(self):\n        return {'threshold': float(self.threshold)}\n\n"
            "    def version(self):\n        return 1\n"
        ),
        config: "def load_config(d):\n    return d\n\ndef _is_int(v):\n    return True\n",
        ha: 'class HALeaders:\n    def take(self):\n        """A gap of up to the timeout."""\n        return 1\n',
    }
    new = {
        check: (
            "class Check:\n"
            "    def __init__(self, t):\n        # One float.\n        self.threshold = float(t)\n\n"
            "    def definition(self):\n        return {'threshold': self.threshold}\n\n"
            "    def version(self):\n        return 1\n"
        ),
        config: (
            "def load_config(d):\n    if d:\n        raise ValueError(d)\n    return d\n\n"
            "def _is_int(v):\n    return True\n"
        ),
        ha: 'class HALeaders:\n    def take(self):\n        """A gap longer than the timeout."""\n        return 1\n',
    }
    assert changed(old, new) == [
        "gregoreo.facts.domain.checks.check.xǁCheckǁ__init____mutmut_*",
        "gregoreo.facts.domain.checks.check.xǁCheckǁdefinition__mutmut_*",
        "gregoreo.ingest.application.config.x_load_config__mutmut_*",
    ]


# --- the command line, over git ---------------------------------------------


def _cli(
    tmp_path: Path, trees: dict[str, dict[str, str]], *revs: str
) -> subprocess.CompletedProcess[str]:
    tools = tmp_path / "tools"
    fake_git.install(tools)
    fake_git.write(tmp_path / "git-state.json", trees)
    work = tmp_path / "work"
    work.mkdir()
    return subprocess.run(
        [sys.executable, str(SCRIPT), *revs],
        cwd=work,
        env={
            "PATH": f"{tools}{os.pathsep}/usr/bin{os.pathsep}/bin",
            "GIT_STATE": str(tmp_path / "git-state.json"),
            "GIT_CALLS": str(tmp_path / "git-calls"),
        },
        capture_output=True,
        text=True,
        timeout=60,
    )


BASE = {
    M: "def f():\n    return 1\n\nclass C:\n    def g(self):\n        return 1\n",
    "gregoreo/facts/n.py": 'def h():\n    """Old."""\n    return 1\n',
    "gregoreo/facts/gone.py": "def k():\n    return 1\n",
    "docs/glossary.md": "def f(): words\n",
    "tests/test_m.py": "def test_f():\n    pass\n",
}
HEAD = {
    M: "def f():\n    return 2\n\nclass C:\n    def g(self):\n        return 1\n",
    "gregoreo/facts/n.py": 'def h():\n    """New."""\n    return 1\n',
    "gregoreo/facts/new.py": "async def a():\n    return 1\n",
    "docs/glossary.md": "def f(): other words\n",
    "tests/test_m.py": "def test_f():\n    assert True\n",
}


def test_the_command_line_prints_one_glob_a_line_for_the_two_revisions(tmp_path: Path) -> None:
    run = _cli(tmp_path, {"0123abc": BASE, "HEAD": HEAD}, "0123abc", "HEAD")
    assert run.returncode == 0, run.stderr
    assert run.stdout.splitlines() == changed(BASE, HEAD)
    assert run.stdout.splitlines() == [
        "gregoreo.facts.m.x_f__mutmut_*",
        "gregoreo.facts.new.x_a__mutmut_*",
    ]


def test_the_command_line_prints_nothing_when_no_function_changed(tmp_path: Path) -> None:
    run = _cli(tmp_path, {"0123abc": BASE, "HEAD": BASE}, "0123abc", "HEAD")
    assert run.returncode == 0, run.stderr
    assert run.stdout == ""


def test_the_command_line_reads_the_revisions_it_is_given(tmp_path: Path) -> None:
    # The base and head named, not the checkout: the same trees under other names.
    run = _cli(tmp_path, {"aaaa": HEAD, "bbbb": BASE, "HEAD": HEAD}, "aaaa", "bbbb")
    assert run.returncode == 0, run.stderr
    assert run.stdout.splitlines() == changed(HEAD, BASE)


def test_the_command_line_fails_when_git_does(tmp_path: Path) -> None:
    run = _cli(tmp_path, {"HEAD": HEAD}, "0123abc", "HEAD")
    assert run.returncode != 0
    assert run.stdout == ""


def test_the_command_line_fails_on_a_head_file_that_does_not_parse(tmp_path: Path) -> None:
    broken = {**HEAD, M: "def f(:\n"}
    run = _cli(tmp_path, {"0123abc": BASE, "HEAD": broken}, "0123abc", "HEAD")
    assert run.returncode != 0
    assert M in run.stderr


def test_the_command_line_says_which_changed_code_mutmut_cannot_mutate(tmp_path: Path) -> None:
    # mutmut 3.10.0 gives no mutant to a method of a class nested in a class
    # (TenantLog.Leaders.check) or to a `def` under a module-level `if`: a
    # change there is a blind spot of the night. No glob for it (one would
    # match nothing), but a line on stderr naming the file and the function,
    # so the log says what went unmutated.
    nested = "class C:\n    class State:\n        def f(self):\n            return {}\n"
    guarded = "import sys\nif sys.platform:\n    def g():\n        return {}\n"
    base = {M: nested.format(1), "gregoreo/facts/n.py": guarded.format(1)}
    head = {M: nested.format(2), "gregoreo/facts/n.py": guarded.format(2)}
    run = _cli(tmp_path, {"0123abc": base, "HEAD": head}, "0123abc", "HEAD")
    assert run.returncode == 0, run.stderr
    assert run.stdout == ""
    [state_f] = [line for line in run.stderr.splitlines() if "C.State.f" in line]
    assert M in state_f
    assert "not mutable" in state_f
    [g] = [line for line in run.stderr.splitlines() if "gregoreo/facts/n.py" in line]
    assert re.search(r"\bg\b", g)
    assert "not mutable" in g


def test_the_command_line_is_silent_on_stderr_when_every_change_is_mutable(
    tmp_path: Path,
) -> None:
    run = _cli(tmp_path, {"0123abc": BASE, "HEAD": HEAD}, "0123abc", "HEAD")
    assert run.returncode == 0, run.stderr
    assert run.stderr == ""
