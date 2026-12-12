"""`kill -9` a real `serve` at seeded random moments; every restart must recover.

spec 2026-12-12-disk-medium-design.md, "Crash tests by killing a process".
One sender POSTs batches, one at a time, while the process rolls tiny
segments (`segment_size` 1024) and runs retention after each roll (a TTL of
2 s, so segments are deleted while the test runs). At a random moment the
process is killed with SIGKILL, and started again: recovery must succeed (it
binds and answers), and the log must keep the acknowledgement rule:

- every batch that got a 204 is present, unless retention may have deleted
  it: then it is stamped before the TTL, and the missing ones are a prefix;
- nothing that was never sent appears;
- the one batch in flight at the kill, whose answer was lost, may be
  present or absent.

What a kill cannot test: it drops the process, not the page cache, so data
written but not synced survives it. The power cut is the system-call sweep's
(tests/test_disk_crashes.py) and LazyFS's job. What it does test: the real
`python -m gregoreo serve`, its threads, its signals, and recovery from
whatever moment the kernel stopped it in, including mid-roll,
mid-retention, and (the kills in STARTUP_KILLS, which land before serve is
bound) mid-recovery. Each phase sends to series of its own (`h{phase}-{h}`),
so older ones age out and retention drops them.

Not tested with a real process: a second serve started while the first
drains after a fail-stop. It needs a filesystem that fills up on command,
which isn't portable, and the flock is held until `os._exit` anyway
(test_main.py's lock tests cover the refusal).
"""

import json
import random
import threading
import time
from pathlib import Path

import pytest

from gregoreo.domain.events import SampleAppended, SeriesDefined
from tests.serve_process import ServeProcess, series
from tests.stores import disk_events

KILLS = 20
STARTUP_KILLS = {3, 8, 13, 18}  # killed a random time after Popen, not after binding
SEED = 20261212
TTL_MS = 2000
HOSTS = 4


def _hosts(phase: int) -> set[str]:
    return {f"h{phase}-{h}" for h in range(HOSTS)}


def _sent_batches(
    process: ServeProcess, phase: int, first: int, stop: threading.Event, out: dict
) -> None:
    """Send batch after batch until stopped or the process is gone.

    Batch n holds one sample per host of the phase, all with value n and one
    timestamp (wall time, so retention judges them as it would real data;
    each batch's later than the last, as one series' samples must be).
    Anything but a lost answer (an assertion, a bug here) is kept in
    out["error"] for the test's thread to raise: a thread's exception would
    otherwise only be printed.
    """
    try:
        n = first
        while not stop.is_set():
            timestamp = max(int(time.time() * 1000), out["last_timestamp"] + 1)
            out["last_timestamp"] = timestamp
            batch = [series({"__name__": "load", "host": h}, timestamp, n) for h in _hosts(phase)]
            out["sent"][n] = (timestamp, phase)
            try:
                code = process.write(batch, timeout=5)
            except OSError:  # killed while the batch was in flight: the answer is lost
                out["lost"].add(n)
                return
            assert code == 204, f"batch {n}: {code}"
            out["acked"].add(n)
            n += 1
    except BaseException as error:
        out["error"] = error


def _recovered(data: Path) -> dict[int, set[tuple[str, int]]]:
    """The batches the log holds: value n -> {(host, timestamp)}."""
    labels: dict = {}
    found: dict[int, set[tuple[str, int]]] = {}
    for recorded in disk_events(data):
        event = recorded.event
        if isinstance(event, SeriesDefined):
            labels[event.series_id] = dict(event.labels.pairs)
        elif isinstance(event, SampleAppended):
            host = labels[event.series_id]["host"]
            found.setdefault(int(event.sample.value), set()).add((host, event.sample.timestamp))
    return found


def _check(kill: int, found: dict[int, set[tuple[str, int]]], out: dict, now: int) -> None:
    # Nothing never sent: every value in the log is a batch we sent, and
    # whole (a batch is one record, all its samples or none).
    for n, samples in found.items():
        assert n in out["acked"] or n in out["lost"], f"kill {kill}: batch {n} never sent"
        timestamp, phase = out["sent"][n]
        assert samples == {(h, timestamp) for h in _hosts(phase)}, (kill, n)
    # Every acknowledged batch, unless retention may have deleted it:
    # retention deletes a segment whose newest sample is older than its
    # wall clock minus the TTL. Its clock was at most `now`, so a batch
    # stamped at or after now - TTL is in a segment it kept.
    missing = out["acked"] - found.keys()
    for n in missing:
        assert out["sent"][n][0] < now - TTL_MS, f"kill {kill}: acknowledged batch {n} is gone"
    # And retention deletes the oldest segments only: what is missing is a
    # prefix, never a gap among older batches that were kept.
    kept = out["acked"] & found.keys()
    if missing and kept:
        assert max(missing) < min(kept), f"kill {kill}: a gap, {sorted(missing)} vs {min(kept)}"


@pytest.mark.process
def test_kill9_at_random_points_recovers(tmp_path):
    config = tmp_path / "config"
    config.mkdir()
    (config / "tenant.json").write_text(
        json.dumps({"segment_size": 1024, "retention": f"{TTL_MS}ms"})
    )
    data = tmp_path / "data"
    data.mkdir()
    rng = random.Random(SEED)
    out: dict = {"sent": {}, "acked": set(), "lost": set(), "last_timestamp": 0}
    deleted_any = False
    startup = 0.1  # seconds from Popen to bound, measured at every start that waits
    unbound_kills = 0

    for kill in range(KILLS):
        if kill in STARTUP_KILLS:
            # Mid-import, mid-recovery or just bound. The first within 20 ms
            # of Popen, before the interpreter and its imports can reach the
            # bind, so `unbound_kills` below can't flake; the others within
            # the time a start took last (about 0.1 s here), capped at 80 ms
            # so one slow start doesn't push them all past the bind.
            process = ServeProcess(config, data, wait=False)
            first = kill == min(STARTUP_KILLS)
            time.sleep(rng.uniform(0.0, 0.02 if first else min(startup, 0.08)))
            unbound_kills += process.url is None
            process.kill9()
        else:
            began = time.monotonic()
            process = ServeProcess(config, data)  # recovery succeeded: it bound
            startup = time.monotonic() - began
            stop = threading.Event()
            sender = threading.Thread(
                target=_sent_batches,
                args=(process, kill, len(out["sent"]), stop, out),
                daemon=True,
            )
            sender.start()
            time.sleep(rng.uniform(0.05, 0.6))
            process.kill9()
            stop.set()
            sender.join(10)
            assert not sender.is_alive()
            assert out.get("error") is None, out["error"]

        now = int(time.time() * 1000)
        found = _recovered(data)
        _check(kill, found, out, now)
        deleted_any = deleted_any or bool(out["acked"] - found.keys())

    final = ServeProcess(config, data)
    try:
        assert final.status()[0] == 200
    finally:
        exit_code = final.terminate()
    assert exit_code == 0
    # The run proved something only if retention deleted, and if some kill
    # caught a batch in flight.
    assert deleted_any
    assert out["lost"]
    assert unbound_kills
    assert len(out["acked"]) > KILLS
