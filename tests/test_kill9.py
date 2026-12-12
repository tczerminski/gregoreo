"""`kill -9` a real `serve` at seeded random moments; every restart must recover.

spec 2026-12-12-disk-medium-design.md, "Crash tests by killing a process".
One sender POSTs batches, one at a time, while the process rolls tiny
segments (`segment_size` 1024) and runs retention after each roll (a TTL of
2 s, so segments are deleted while the test runs). At a random moment the
process is killed with SIGKILL, and started again: recovery must succeed (it
binds and answers), and the log must keep the acknowledgement rule:

- every batch that got a 204 is present, unless retention may have deleted
  it (see `_retained`);
- nothing that was never sent appears;
- the one batch in flight at the kill, whose answer was lost, may be
  present or absent.

What a kill cannot test: it drops the process, not the page cache, so data
written but not synced survives it. The power cut is the system-call sweep's
(tests/test_disk_crashes.py) and LazyFS's job. What it does test: the real
`python -m gregoreo serve`, its threads, its signals, and recovery from
whatever moment the kernel stopped it in, including mid-roll and
mid-retention.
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
SEED = 20261212
TTL_MS = 2000
HOSTS = 4


def _sent_batches(process: ServeProcess, first: int, stop: threading.Event, out: dict) -> None:
    """Send batch after batch until stopped or the process is gone.

    Batch n holds one sample per host, all with value n and one timestamp
    (wall time, so retention judges them as it would real data; each batch's
    later than the last, as one series' samples must be).
    """
    n = first
    while not stop.is_set():
        timestamp = max(int(time.time() * 1000), out["last_timestamp"] + 1)
        out["last_timestamp"] = timestamp
        batch = [series({"__name__": "load", "host": f"h{h}"}, timestamp, n) for h in range(HOSTS)]
        out["sent"][n] = timestamp
        try:
            code = process.write(batch, timeout=5)
        except OSError:  # killed while the batch was in flight: the answer is lost
            out["lost"].add(n)
            return
        assert code == 204, f"batch {n}: {code}"
        out["acked"].add(n)
        n += 1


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

    for kill in range(KILLS):
        process = ServeProcess(config, data)  # recovery succeeded: it bound
        stop = threading.Event()
        sender = threading.Thread(
            target=_sent_batches, args=(process, len(out["sent"]), stop, out), daemon=True
        )
        sender.start()
        time.sleep(rng.uniform(0.05, 0.6))
        process.kill9()
        stop.set()
        sender.join(10)
        assert not sender.is_alive()

        now = int(time.time() * 1000)
        found = _recovered(data)
        # Nothing never sent: every value in the log is a batch we sent, and
        # whole (a batch is one record, all its samples or none).
        for n, samples in found.items():
            assert n in out["acked"] or n in out["lost"], f"kill {kill}: batch {n} never sent"
            assert samples == {(f"h{h}", out["sent"][n]) for h in range(HOSTS)}, (kill, n)
        # Every acknowledged batch, unless retention may have deleted it:
        # retention deletes a segment whose newest sample is older than its
        # wall clock minus the TTL. Its clock was at most `now`, so a batch
        # stamped at or after now - TTL is in a segment it kept.
        for n in out["acked"]:
            if out["sent"][n] >= now - TTL_MS:
                assert n in found, f"kill {kill}: acknowledged batch {n} is gone"
        deleted_any = deleted_any or any(n not in found for n in out["acked"])

    final = ServeProcess(config, data)
    try:
        assert final.status()[0] == 200
    finally:
        exit_code = final.terminate()
    assert exit_code == 0
    # The run proved something about retention only if it deleted.
    assert deleted_any
    assert len(out["acked"]) > KILLS
