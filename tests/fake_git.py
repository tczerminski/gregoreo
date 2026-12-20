"""A stand-in `git` for the tests of the nightly's selection: the image the
tests run in has no git, and the selection is about the trees git reads, not
about git.

`install(tools)` writes an executable `git` into `tools` that answers from
the JSON file the `GIT_STATE` environment variable names (`write`), holding:

- `answers`: a command line (its arguments joined by spaces) and the text it
  prints, for the commands that find a revision (`rev-list`, `merge-base`);
  an answer of `null` fails as git does (exit 128);
- `trees`: a revision and its files, each a path and its text.

It records every call, one JSON list of arguments a line, in the file the
`GIT_CALLS` environment variable names. Besides the answers it knows the
commands that read trees, as git answers them:

- `ls-tree -r --name-only <rev> [-- <path>...]`, `--full-tree` allowed: the
  paths of the tree, those under a given path (a directory or a file) only;
- `show <rev>:<path>` and `cat-file -p|blob <rev>:<path>`: the file's text,
  exit 128 for a path the tree does not hold;
- `diff --name-only <rev> <rev> [-- <pathspec>...]`: the paths whose text
  differs, or which one tree lacks; a pathspec with a wildcard matches as
  git's does (`*` crosses `/`), one without matches a path or a directory.

An unknown revision exits 128. Any other command exits 2 naming itself, so a
script that needs more of git than this says so rather than misreading.
"""

import json
import sys
from pathlib import Path
from typing import Any

_GIT = r"""
import fnmatch
import json
import os
import sys

state = json.loads(open(os.environ["GIT_STATE"], encoding="utf-8").read())
args = sys.argv[1:]
with open(os.environ["GIT_CALLS"], "a", encoding="utf-8") as log:
    log.write(json.dumps(args) + "\n")


def out(text):
    sys.stdout.buffer.write(text.encode("utf-8"))


def fail(message, code=128):
    sys.stderr.write(message + "\n")
    sys.exit(code)


def tree(rev):
    if rev not in state["trees"]:
        fail(f"fatal: bad revision '{rev}'")
    return state["trees"][rev]


def split(rest):
    if "--" in rest:
        i = rest.index("--")
        return rest[:i], rest[i + 1:]
    return rest, []


def within(path, specs):
    for spec in specs:
        if any(c in spec for c in "*?["):
            if fnmatch.fnmatchcase(path, spec):
                return True
        elif path == spec.rstrip("/") or path.startswith(spec.rstrip("/") + "/"):
            return True
    return not specs


line = " ".join(args)
if line in state["answers"]:
    answer = state["answers"][line]
    if answer is None:
        fail(f"fatal: the test's answer to `git {line}` is a failure")
    out(answer)
    sys.exit(0)
match args:
    case ["ls-tree", *rest]:
        options, specs = split(rest)
        revs = [a for a in options if not a.startswith("-")]
        flags = {a for a in options if a.startswith("-")}
        if len(revs) != 1 or not {"-r", "--name-only"} <= flags <= {"-r", "--name-only", "--full-tree"}:
            fail(f"the test's stand-in git does not know: git {line}", 2)
        out("".join(p + "\n" for p in sorted(tree(revs[0])) if within(p, specs)))
    case ["show", spec] | ["cat-file", "-p" | "blob", spec] if ":" in spec:
        rev, _, path = spec.partition(":")
        files = tree(rev)
        if path not in files:
            fail(f"fatal: path '{path}' does not exist in '{rev}'")
        out(files[path])
    case ["diff", "--name-only", old, new, *rest] if not rest or rest[0] == "--":
        a, b = tree(old), tree(new)
        _, specs = split(rest)
        out("".join(p + "\n" for p in sorted(a.keys() | b.keys()) if a.get(p) != b.get(p) and within(p, specs)))
    case _:
        fail(f"the test's stand-in git does not know: git {line}", 2)
"""


def install(tools: Path) -> None:
    """Writes the stand-in `git` into `tools`; it answers from the file the
    `GIT_STATE` environment variable names (`write`)."""
    tools.mkdir(parents=True, exist_ok=True)
    (tools / "git").write_text(f"#!{sys.executable}\n{_GIT}")
    (tools / "git").chmod(0o755)


def write(
    state: Path,
    trees: dict[str, dict[str, str]],
    answers: dict[str, str | None] | None = None,
) -> None:
    """The revisions and answers the stand-in reads."""
    data: dict[str, Any] = {"answers": answers or {}, "trees": trees}
    state.write_text(json.dumps(data))


def calls(log: Path) -> list[list[str]]:
    """Every call made so far, in order."""
    if not log.exists():
        return []
    return [json.loads(line) for line in log.read_text().splitlines()]
