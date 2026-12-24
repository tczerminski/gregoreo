"""Every broad `except` of gregoreo/ has a hostile part, an outcome and a limit.

A broad handler (`except Exception`, ruff's BLE001) is allowed in gregoreo/
only with a per-line waiver that names its outcome in brackets:
`# noqa: BLE001 (quarantines the projection)`. Each one is held here by two
tests in the module that owns its setup: one where the part it guards
raises an `Exception` and the bracket's outcome follows, and one where that
part raises something that is not an `Exception` (`Dies`, below, as
`SystemExit` and `KeyboardInterrupt` are not), which must pass through the
handler unchanged. A handler narrowed by a later cleanup fails the first;
one widened to `BaseException` fails the second.

One row catches `BaseException` on purpose: `close_all`, which closes the files
that are left before anything goes on. Such a handler must raise what it caught to
its caller: the first failure as itself, the later ones as its notes, once the
other files are closed. Its two tests hold that, for an `Exception` and for what
is not one, and it fails the second when narrowed to `Exception`. No other row may
do so: the line of each waiver is pinned in tests/test_type_gate.py.

A waiver is known by its file, the function its handler sits in, and its
reason, not by its line, so an edit above it moves no row.
"""

import ast
import re
from collections import Counter

from tests.test_code_style import ROOT, package


class Dies(BaseException):
    """What a part raises that is not an error of the code's: it must pass a
    broad handler unchanged, as `SystemExit` and `KeyboardInterrupt` do."""


Waiver = tuple[str, str, str]  # (path, enclosing function, reason)

# One row per waiver: what the part raising an `Exception` leads to, and the
# part raising `Dies` (`close_all`: raised as itself, once the others are closed).
WAIVERS: list[tuple[Waiver, tuple[str, ...]]] = [
    (
        ("gregoreo/facts/domain/events.py", "of", "a fallback name"),
        (
            "tests/test_event_log.py::test_an_error_value_is_made_from_any_exception_type",
            "tests/test_event_log.py::test_an_error_value_lets_what_is_not_an_exception_pass",
        ),
    ),
    (
        ("gregoreo/facts/domain/events.py", "of", "a fallback text"),
        (
            "tests/test_event_log.py::test_an_error_value_is_made_from_any_exception",
            "tests/test_event_log.py::test_an_error_value_lets_what_is_not_an_exception_pass",
        ),
    ),
    (
        (
            "gregoreo/facts/infrastructure/medium.py",
            "close_all",
            "raised once the others are closed",
        ),
        (
            "tests/test_log_closing.py::test_the_first_failed_close_is_raised_once_the_others_are_closed",
            "tests/test_log_closing.py::test_a_close_that_ends_the_process_ends_it_once_the_others_are_closed",
        ),
    ),
    (
        (
            "gregoreo/ingest/application/deciding.py",
            "decide",
            "the store quarantines the check",
        ),
        (
            "tests/test_quarantine.py::test_failing_check_is_quarantined_and_the_others_keep_working",
            "tests/test_quarantine.py::test_a_check_that_ends_the_process_is_not_quarantined",
        ),
    ),
    (
        ("gregoreo/ingest/application/store.py", "_deliver_round", "ends the round, tried again"),
        (
            "tests/test_quarantine.py::test_decisions_made_before_the_failure_are_still_owed_after_restart",
            "tests/test_quarantine.py::test_a_notifier_that_ends_the_process_ends_the_round_unanswered",
        ),
    ),
    (
        ("gregoreo/ingest/application/store.py", "subscribe", "quarantines the projection"),
        (
            "tests/test_quarantine.py::test_check_failing_during_warm_up_is_quarantined",
            "tests/test_quarantine.py::test_a_projection_that_ends_the_process_in_warm_up_is_not_quarantined",
        ),
    ),
    (
        ("gregoreo/ingest/application/store.py", "_apply_to", "quarantines the projection"),
        (
            "tests/test_quarantine.py::test_a_projection_failing_on_a_delivery_round_is_quarantined",
            "tests/test_quarantine.py::test_a_projection_that_ends_the_process_is_not_quarantined",
        ),
    ),
    (
        ("gregoreo/ingest/application/store.py", "_dispatch", "quarantines the projection"),
        (
            "tests/test_quarantine.py::test_plain_projection_is_quarantined_too",
            "tests/test_quarantine.py::test_a_projection_that_ends_the_process_is_not_quarantined",
        ),
    ),
    (
        ("gregoreo/ingest/application/store.py", "_dispatch", "quarantines the projection"),
        (
            "tests/test_quarantine.py::test_a_check_raising_on_no_sample_has_no_cause",
            "tests/test_quarantine.py::test_a_projection_that_ends_the_process_is_not_quarantined",
        ),
    ),
    (
        (
            "gregoreo/ingest/adapters/remote_write/http_ingest.py",
            "log_failure_exits",
            "a failed log: exits",
        ),
        (
            "tests/test_serve_loop.py::test_an_append_that_raises_is_fail_stop",
            "tests/test_serve_loop.py::test_a_compaction_step_that_raises_is_fail_stop",
            "tests/test_serve_loop.py::test_what_ends_the_process_is_no_log_failure",
        ),
    ),
    (
        (
            "gregoreo/ingest/infrastructure/build_child.py",
            "main",
            "reported to the parent, as a failed build",
        ),
        (
            "tests/test_build_child.py::test_a_failed_build_exits_1_and_says_why",
            "tests/test_build_child.py::test_what_ends_the_child_is_no_failed_build",
        ),
    ),
    (
        (
            "gregoreo/query/application/single_flight.py",
            "once",
            "raises it as LogRefused, by its text",
        ),
        (
            "tests/test_series_cache_rules.py::test_a_waiter_still_fails_when_the_leaders_error_cannot_be_copied",
            "tests/test_series_cache_rules.py::test_a_copy_that_ends_the_process_reaches_the_waiter",
        ),
    ),
]


def waivers(sources: dict[str, str]) -> list[Waiver]:
    """Each `except` of `sources` whose line waives BLE001, as (path, the
    function it sits in, the reason in brackets). Sorted."""
    reason = re.compile(r"#\s*noqa:\s*BLE001\s*\((?P<why>[^)]*)\)")
    found = []
    for path, source in sources.items():
        lines = source.splitlines()

        def visit(node: ast.AST, function: str, path: str = path, lines: list[str] = lines) -> None:
            if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
                function = node.name
            if isinstance(node, ast.ExceptHandler) and "BLE001" in lines[node.lineno - 1]:
                match = reason.search(lines[node.lineno - 1])
                found.append((path, function, match["why"] if match else ""))
            for child in ast.iter_child_nodes(node):
                visit(child, function)

        visit(ast.parse(source, path), "")
    return sorted(found)


def test_every_waiver_has_its_row() -> None:
    found = waivers(package())
    listed = sorted(waiver for waiver, _ in WAIVERS)
    assert Counter(found) == Counter(listed), "\n".join(map(str, found))


def test_every_test_a_row_names_exists() -> None:
    missing = []
    for _, tests in WAIVERS:
        for test in tests:
            path, name = test.split("::")
            tree = ast.parse((ROOT / path).read_text(encoding="utf-8"))
            if not any(isinstance(n, ast.FunctionDef) and n.name == name for n in tree.body):
                missing.append(test)
    assert missing == []


def test_the_scan_finds_a_waiver_by_its_function_and_reason() -> None:
    source = (
        "def f():\n"
        "    def g():\n"
        "        try:\n            pass\n"
        "        except Exception:  # noqa: BLE001 (a reason)\n            pass\n"
        "    try:\n        pass\n"
        "    except Exception:  # noqa: BLE001\n        pass\n"
        "    try:\n        pass\n"
        "    except Exception:  # an ordinary comment\n        pass\n"
    )
    assert waivers({"m.py": source}) == [("m.py", "f", ""), ("m.py", "g", "a reason")]
