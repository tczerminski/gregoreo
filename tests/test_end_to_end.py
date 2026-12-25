"""ingest → checks → query → deliver, as real processes on one host (ADR 0065).

Samples enter by remote write to the gateway here, and by the ingest port in
tests/test_port_process.py. `query` answers from the same data directory, and
`deliver` follows its audit, appends each notification to its journal,
which the test reads back, and reports it to `ingest` through the port.

Every wait on a process is bounded by `DEADLINE`, and every process started
is killed in a `finally` if it is still running.
"""

import json
import os
import select
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import IO, Any

import pytest

from gregoreo.ingest.application.config import load_config
from tests.ingest_process import ROOT, Gateway, IngestProcess, series
from tests.proc import threads
from tests.test_query_http import get

pytestmark = pytest.mark.process

# The wire config tests/test_main.py uses: one check, no `independent_by`, so
# every series is in the one group {}.
CHECK = {"type": "threshold", "name": "hot", "matcher": {"__name__": "temp"}, "threshold": 0.9}
SERIES = {"__name__": "temp", "host": "a"}
DEADLINE = 20.0
HEALTHY = {"status": "ok", "problems": [], "owed": {"count": 0}}
# A half line, as a `deliver` killed mid-write leaves it: no JSON object.
TORN = b'{"notification":"alert_transition","audit_off'


@pytest.fixture
def config(tmp_path: Path) -> Path:
    directory = tmp_path / "config"
    (directory / "checks").mkdir(parents=True)
    (directory / "checks" / "hot.json").write_text(json.dumps(CHECK))
    return directory


@pytest.fixture
def data(tmp_path: Path) -> Path:
    directory = tmp_path / "data"
    directory.mkdir()
    return directory


def start(*arguments: str) -> subprocess.Popen[str]:
    """`python -m gregoreo` with `arguments`, its stderr kept for the report."""
    return subprocess.Popen(
        [sys.executable, "-m", "gregoreo", *arguments],
        cwd=ROOT,
        env={**os.environ, "PYTHONPATH": str(ROOT)},
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )


def start_deliver(data: Path, journal: Path, socket: Path) -> subprocess.Popen[str]:
    return start("deliver", "--data", str(data), "--journal", str(journal), "--socket", str(socket))


def terminate(process: subprocess.Popen[str]) -> tuple[int, str]:
    """SIGTERM, then its exit code and what it wrote to stderr."""
    process.send_signal(signal.SIGTERM)
    _, err = process.communicate(timeout=DEADLINE)
    return process.returncode, err


def killed(*processes: subprocess.Popen[str] | IngestProcess) -> None:
    """Kill whatever is still running: a failed test leaves no child behind."""
    for process in processes:
        # An IngestProcess's stderr is its drain thread's to close.
        child = process.proc if isinstance(process, IngestProcess) else process
        if child.poll() is None:
            child.kill()
            child.wait(10)
        if not isinstance(process, IngestProcess):
            stderr(child).close()


def stderr(process: subprocess.Popen[str]) -> IO[str]:
    """A child's stderr: `start` always pipes it."""
    assert process.stderr is not None
    return process.stderr


def lines(journal: Path) -> list[bytes]:
    """The journal's `\\n`-terminated lines (a torn tail is not one)."""
    if not journal.exists():
        return []
    return journal.read_bytes().split(b"\n")[:-1]


def wait_for_lines(journal: Path, count: int, deliver: subprocess.Popen[str]) -> list[bytes]:
    """Until the journal holds `count` complete lines, at most DEADLINE seconds."""
    deadline = time.monotonic() + DEADLINE
    while len(held := lines(journal)) < count:
        if deliver.poll() is not None:
            raise AssertionError(
                f"deliver exited with {deliver.returncode}: {stderr(deliver).read()}"
            )
        assert time.monotonic() < deadline, f"the journal holds {held}, not {count} lines"
        time.sleep(0.05)
    return held


def listening(query: subprocess.Popen[str]) -> str:
    """`query`'s URL from the one line it prints once bound, at most DEADLINE seconds."""
    ready, _, _ = select.select([stderr(query)], [], [], DEADLINE)
    assert ready, "query did not print its listening line"
    line = stderr(query).readline()
    assert line.startswith("gregoreo listening on 127.0.0.1:"), line
    return "http://" + line.removeprefix("gregoreo listening on ").strip()


def opening_lsn(url: str) -> int:
    """The opening LSN `query` shows for hot's one episode, once it shows one."""
    deadline = time.monotonic() + DEADLINE
    while True:
        status, _, body = get(url, "/api/checks/hot")
        if status == 200 and (episodes := json.loads(body)["episodes"]):
            [episode] = episodes
            lsn: int = episode["opened"]["lsn"]
            return lsn
        assert time.monotonic() < deadline, f"query shows no episode of hot: {status} {body!r}"
        time.sleep(0.05)


def transition(line: bytes) -> dict[str, Any]:
    """A journal line without its audit position, which no input determines."""
    held: dict[str, Any] = json.loads(line)
    assert type(held.pop("audit_offset")) is int
    assert type(held.pop("audit_index")) is int
    return held


def expected(version: str, states: tuple[str, str], timestamp: int, value: float) -> dict[str, Any]:
    """The line an alert transition of hot must be, from the samples written."""
    return {
        "notification": "alert_transition",
        "check": "hot",
        "version": version,
        "group": {},
        "from": states[0],
        "to": states[1],
        "timestamp": timestamp,
        "cause": "sample",
        "series": SERIES,
        "value": value,
    }


def test_a_sample_is_shown_by_query_and_journaled_by_deliver(
    tmp_path: Path, config: Path, data: Path, gateway: Gateway
) -> None:
    [check] = load_config(config).checks
    journal = tmp_path / "journal.jsonl"
    ingest = IngestProcess(config, data, gateway.path)
    deliver = start_deliver(data, journal, gateway.path)
    query = start("query", "--data", str(data), "--config", str(config), "--port", "0")
    try:
        url = listening(query)
        t = int(time.time() * 1000) - 60_000
        assert gateway.write([series(SERIES, t, 0.95)]) == 204
        assert gateway.write([series(SERIES, t + 15_000, 0.5)]) == 204
        first, second = wait_for_lines(journal, 2, deliver)
        fired, resolved = transition(first), transition(second)
        assert fired.pop("lsn") == opening_lsn(url)
        assert fired == expected(check.version, ("ok", "firing"), t, 0.95)
        assert resolved.pop("lsn") > json.loads(first)["lsn"]
        assert resolved == expected(check.version, ("firing", "ok"), t + 15_000, 0.5)
        nothing_owed(gateway)
        assert terminate(query)[0] == 0
        assert terminate(deliver)[0] == 0
        assert ingest.terminate() == 0
        assert len(lines(journal)) == 2
    finally:
        killed(query, deliver, ingest)


def nothing_owed(gateway: Gateway) -> None:
    """Until the gateway says that `ingest` owes nothing, at most DEADLINE seconds."""
    deadline = time.monotonic() + DEADLINE
    while (answer := gateway.status()) != (200, HEALTHY):
        assert time.monotonic() < deadline, f"still owed: {answer}"
        time.sleep(0.05)


def _restarted(
    tmp_path: Path, config: Path, data: Path, gateway: Gateway, torn: bytes
) -> list[bytes]:
    """Two lines journaled, `deliver` stopped, `torn` appended to its journal, a
    third firing written, `deliver` started again: the journal's bytes split
    at each `\\n` (its last piece, after the final one, left out)."""
    [check] = load_config(config).checks
    journal = tmp_path / "journal.jsonl"
    ingest = IngestProcess(config, data, gateway.path)
    deliver = start_deliver(data, journal, gateway.path)
    again = None
    try:
        t = int(time.time() * 1000) - 60_000
        assert gateway.write([series(SERIES, t, 0.95)]) == 204
        assert gateway.write([series(SERIES, t + 15_000, 0.5)]) == 204
        before = wait_for_lines(journal, 2, deliver)
        nothing_owed(gateway)
        assert terminate(deliver)[0] == 0
        with journal.open("ab") as file:
            file.write(torn)
        assert gateway.write([series(SERIES, t + 30_000, 0.95)]) == 204
        again = start_deliver(data, journal, gateway.path)
        wait_for_lines(journal, 3 + (1 if torn else 0), again)
        assert terminate(again)[0] == 0
        assert ingest.terminate() == 0
        held = lines(journal)
        assert held[:2] == before  # the two lines before the stop, byte for byte
        refired = transition(held[-1])
        refired.pop("lsn")
        assert refired == expected(check.version, ("ok", "firing"), t + 30_000, 0.95)
        return held
    finally:
        killed(deliver, ingest, *([again] if again is not None else []))


def test_a_restarted_deliver_tells_only_what_is_still_owed(
    tmp_path: Path, config: Path, data: Path, gateway: Gateway
) -> None:
    held = _restarted(tmp_path, config, data, gateway, b"")
    assert len(held) == 3


def test_deliver_ends_a_torn_last_line_and_tells_what_is_owed(
    tmp_path: Path, config: Path, data: Path, gateway: Gateway
) -> None:
    held = _restarted(tmp_path, config, data, gateway, TORN)
    # The half line stands alone, sealed, and the third notification follows it whole.
    assert len(held) == 4
    assert held[2] == TORN


def test_deliver_started_before_ingest_journals_its_first_write(
    tmp_path: Path, config: Path, data: Path, gateway: Gateway
) -> None:
    """`deliver` on a data directory no `ingest` has written yet: it follows
    an audit that does not exist, and journals the first firing once
    `ingest` has started and written it."""
    [check] = load_config(config).checks
    journal = tmp_path / "journal.jsonl"
    deliver = start_deliver(data, journal, gateway.path)
    ingest = None
    try:
        # The journal is created at deliver's open, after the data directory's:
        # from then on it is running, before any audit exists.
        deadline = time.monotonic() + DEADLINE
        while not journal.exists():
            assert deliver.poll() is None, stderr(deliver).read()
            assert time.monotonic() < deadline, "deliver did not open its journal"
            time.sleep(0.05)
        ingest = IngestProcess(config, data, gateway.path)
        t = int(time.time() * 1000) - 60_000
        assert gateway.write([series(SERIES, t, 0.95)]) == 204
        [line] = wait_for_lines(journal, 1, deliver)
        fired = transition(line)
        fired.pop("lsn")
        assert fired == expected(check.version, ("ok", "firing"), t, 0.95)
        assert terminate(deliver)[0] == 0
        assert ingest.terminate() == 0
    finally:
        killed(deliver, *([ingest] if ingest is not None else []))


def test_a_deliver_with_another_journal_tells_nothing_twice(
    tmp_path: Path, config: Path, data: Path, gateway: Gateway
) -> None:
    """What was delivered is in the log, not in the journal: one that is lost, or a second
    one, changes nothing."""
    first, second = tmp_path / "first.jsonl", tmp_path / "second.jsonl"
    ingest = IngestProcess(config, data, gateway.path)
    deliver = start_deliver(data, first, gateway.path)
    again = None
    try:
        t = int(time.time() * 1000) - 60_000
        assert gateway.write([series(SERIES, t, 0.95)]) == 204
        wait_for_lines(first, 1, deliver)
        nothing_owed(gateway)
        assert terminate(deliver) == (0, "")
        again = start_deliver(data, second, gateway.path)
        assert gateway.write([series(SERIES, t + 15_000, 0.5)]) == 204
        [line] = wait_for_lines(second, 1, again)
        assert transition(line)["to"] == "ok"
        nothing_owed(gateway)
        assert terminate(again) == (0, "")
        assert ingest.terminate() == 0
        assert len(lines(second)) == 1
    finally:
        killed(deliver, ingest, *([again] if again is not None else []))


def test_deliver_has_one_thread_with_ingest_there_and_away(
    tmp_path: Path, config: Path, data: Path, gateway: Gateway
) -> None:
    # tests/test_architecture.py holds that it imports none to start; this counts those the
    # running process has, whoever started them, as tests/test_one_thread.py does.
    journal = tmp_path / "journal.jsonl"
    ingest = IngestProcess(config, data, gateway.path)
    deliver = start_deliver(data, journal, gateway.path)
    try:
        t = int(time.time() * 1000) - 60_000
        assert gateway.write([series(SERIES, t, 0.95)]) == 204
        wait_for_lines(journal, 1, deliver)
        assert threads(deliver.pid) == 1
        nothing_owed(gateway)
        # Killed at once, so the next report may be one that nobody takes.
        assert gateway.write([series(SERIES, t + 15_000, 0.5)]) == 204
        ingest.kill9()
        wait_for_lines(journal, 2, deliver)
        assert threads(deliver.pid) == 1
        assert terminate(deliver) == (0, "")
    finally:
        killed(deliver, ingest)
