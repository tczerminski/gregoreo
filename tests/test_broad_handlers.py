"""Every broad `except` of gregoreo/ has a hostile part, an outcome and a limit.

A broad handler (`except Exception`, ruff's BLE001) is allowed in gregoreo/
only with a per-line waiver that names its outcome in brackets:
`# noqa: BLE001 (quarantines the projection)`. Each one is held here by two
tests in the module that owns its setup: one where the part it guards
raises an `Exception` and the bracket's outcome follows, and one where that
part raises something that is not an `Exception` (`Dies`, below, as
`SystemExit` and `KeyboardInterrupt` are not), which must pass through the
handler unchanged. A handler narrowed by a later cleanup fails the first;
one widened to `BaseException` fails the second. Three handlers catch
`BaseException` on purpose: a build's future (it holds what the child
raised, never the writer's), and the two halves of the writer's start:
on the writer thread, whatever the first view raised is handed to start()
untouched; on the caller's thread, start() refuses every request with it,
closes the store and raises it again. Each has a `BaseException` as its
hostile part, and the outcome is the same.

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
# part raising `Dies` (or, for the three that catch it, a `BaseException`).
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
        ("gregoreo/ingest/infrastructure/compactor.py", "_built", "gives up the build"),
        (
            "tests/test_compactor.py::test_a_build_that_comes_back_as_a_base_exception_is_a_warning",
            "tests/test_compactor.py::test_a_failed_build_is_given_up_whatever_it_raised",
        ),
    ),
    (
        ("gregoreo/ingest/infrastructure/compactor.py", "maybe_start", "gives up the build"),
        (
            "tests/test_compactor.py::test_a_build_that_keeps_failing_with_no_delay_never_recurses",
            "tests/test_compactor.py::test_a_pool_that_ends_the_process_is_not_given_up",
        ),
    ),
    (
        (
            "gregoreo/ingest/infrastructure/writer.py",
            "start",
            "refuses every request, closes the store, raises it",
        ),
        (
            "tests/test_writer.py::test_a_first_view_that_fails_fails_start",
            "tests/test_writer.py::test_start_hears_a_writer_thread_that_dies_of_any_kind",
        ),
    ),
    (
        ("gregoreo/ingest/infrastructure/writer.py", "_run", "hands it to start, untouched"),
        (
            "tests/test_writer.py::test_start_raises_a_first_view_error_that_cannot_be_put_into_words",
            "tests/test_writer.py::test_start_hears_a_writer_thread_that_dies_of_any_kind",
        ),
    ),
    (
        (
            "gregoreo/ingest/infrastructure/writer.py",
            "_run_posted",
            "a failed log: refuses, and exits",
        ),
        (
            "tests/test_writer.py::test_a_posted_item_that_raises_is_fail_stop",
            "tests/test_writer.py::test_what_ends_the_process_is_no_log_failure",
        ),
    ),
    (
        ("gregoreo/ingest/infrastructure/writer.py", "_handle", "a failed log: refuses, and exits"),
        (
            "tests/test_writer.py::test_after_a_log_failure_nothing_more_is_taken",
            "tests/test_writer.py::test_what_ends_the_process_is_no_log_failure",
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
