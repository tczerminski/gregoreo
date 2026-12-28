"""`python -m gregoreo deliver` in this process: what tests/test_deliver_main.py and
tests/test_deliver_main_reports.py share.

`main` runs with an `on_signal` that calls the handler at once, as SIGTERM arriving right
after the handlers are installed would: one poll runs, then `deliver` stops.
"""

import json
import os
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from gregoreo.__main__ import main
from gregoreo.deliver.adapters.journal.journal import Journal
from gregoreo.deliver.application.deliverer import Deliverer
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest import open_store
from gregoreo.ingest.application.config import load_config
from tests.given_checks import check_from, definitions_of
from tests.stores import leave_in_force

# The wire config tests/test_main.py uses: one check, no `independent_by`, so
# every series is in the one group {}.
CHECK = {"type": "threshold", "name": "hot", "matcher": {"__name__": "temp"}, "threshold": 0.9}
T = 1_765_000_000_000
SERIES = {"__name__": "temp", "host": "a"}
NEWS = Owed.Summary(0, 0)  # what `ingest` says before it first acknowledges


def config_in(tmp_path: Path) -> Path:
    directory = tmp_path / "config"
    directory.mkdir()
    return directory


def tree(path: Path) -> list[tuple[str, int, int, bytes | None]]:
    """Every entry under `path`: its name, size, mode and bytes (None for a directory)."""
    return sorted(
        (
            str(p.relative_to(path)),
            p.lstat().st_size,
            p.lstat().st_mode,
            None if p.is_dir() else p.read_bytes(),
        )
        for p in path.rglob("*")
    )


def appended(config: Path, data: Path, *samples: tuple[int, float]) -> list[int]:
    """`samples` (timestamp, value) of SERIES written by a store on `data`, which has
    CHECK alone in force; their LSNs."""
    with (
        DiskMedium(data, base_of) as medium,
        open_store(medium, load_config(config), lambda: T + 60_000) as store,
    ):
        leave_in_force(store, definitions_of([CHECK]))
        lsns = [store.append(SERIES, timestamp, value) for timestamp, value in samples]
    admitted = [lsn for lsn in lsns if lsn is not None]
    assert len(admitted) == len(lsns), lsns
    return admitted


def written(config: Path, data: Path) -> list[int]:
    """hot fires at T on 0.95 and resolves at T + 15 s on 0.5; the samples' LSNs."""
    return appended(config, data, (T, 0.95), (T + 15_000, 0.5))


def assert_journaled(journal: Path, fired: int, resolved: int) -> None:
    """The journal holds exactly hot's firing at T and its resolving at T + 15 s,
    every key from the inputs (the audit positions only ordered: no input
    determines them)."""
    check = check_from(CHECK)
    raw = journal.read_bytes()
    assert raw.endswith(b"\n")
    assert raw.count(b"\n") == 2
    first, second = (json.loads(line) for line in raw.splitlines())
    common = {
        "notification": "alert_transition",
        "check": "hot",
        "version": check.version,
        "group": {},
        "cause": "sample",
        "series": SERIES,
    }
    positions = []
    for line, lsn, states, timestamp, value in (
        (first, fired, ("ok", "firing"), T, 0.95),
        (second, resolved, ("firing", "ok"), T + 15_000, 0.5),
    ):
        offset, index = line.pop("audit_offset"), line.pop("audit_index")
        assert type(offset) is int
        assert type(index) is int
        assert offset >= 0
        assert index >= 0
        positions.append((offset, index))
        assert line == common | {
            "lsn": lsn,
            "from": states[0],
            "to": states[1],
            "timestamp": timestamp,
            "value": value,
        }
    assert positions[0] < positions[1]


def keep(monkeypatch: pytest.MonkeyPatch) -> list[object]:
    """Every `Journal`, `DiskMedium` and `Deliverer` `deliver` makes, kept alive past
    `main`.

    Without it, CPython's garbage collection would close what `deliver` left
    open as `run` returns, and a missing close would go unseen by
    `open_files`; the `Deliverer` is kept for its final state. Patched where
    the composition root names them.
    """
    held: list[object] = []

    # A subclass, not a function: the patched name stays the class.
    # One mixin before each class: its __init__ keeps the instance, then
    # hands on to the class's own.
    class Kept:
        def __init__(self, *args: Any, **options: Any) -> None:
            super().__init__(*args, **options)
            held.append(self)

    class KeptJournal(Kept, Journal):
        pass

    class KeptMedium(Kept, DiskMedium):
        pass

    class KeptDeliverer(Kept, Deliverer):
        pass

    monkeypatch.setattr("gregoreo.deliver.compose.Journal", KeptJournal)
    monkeypatch.setattr("gregoreo.deliver.compose.DiskMedium", KeptMedium)
    monkeypatch.setattr("gregoreo.deliver.compose.Deliverer", KeptDeliverer)
    return held


def final_states(kept: list[object]) -> list[Deliverer.State]:
    return [made.state for made in kept if isinstance(made, Deliverer)]


def open_files(*paths: Path) -> list[str]:
    """This process's open file descriptors that name `paths` or anything under them
    (Linux: /proc/self/fd)."""
    names = [os.path.realpath(path) for path in paths]
    held = []
    for fd in os.listdir("/proc/self/fd"):
        try:
            target = os.readlink(f"/proc/self/fd/{fd}")
        except OSError:  # the fd listdir itself held, closed since
            continue
        if any(target == name or target.startswith(name + os.sep) for name in names):
            held.append(target)
    return held


class AtOnce:
    """An `on_signal` that keeps each handler and calls it at once: a stop is asked
    before the first poll has run."""

    def __init__(self) -> None:
        self.installed: list[int] = []

    def __call__(self, number: int, handler: Callable[[int, object], object]) -> None:
        self.installed.append(number)
        handler(number, None)


def arguments(data: Path, journal: Path, port: Path) -> list[str]:
    return ["deliver", "--data", str(data), "--journal", str(journal), "--socket", str(port)]


def deliver(data: Path, journal: Path, port: Path) -> tuple[int, AtOnce]:
    signals = AtOnce()
    return main(arguments(data, journal, port), on_signal=signals), signals


def refused(
    capsys: pytest.CaptureFixture[str], data: Path, journal: Path, port: Path, code: int
) -> str:
    """`deliver` expected to exit `code`: nothing on stdout, one line on stderr."""
    assert deliver(data, journal, port)[0] == code
    out, err = capsys.readouterr()
    assert out == ""
    assert err.count("\n") == 1, err
    assert err.endswith("\n"), err
    return err
