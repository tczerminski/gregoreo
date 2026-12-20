"""The acknowledgement rule of a store killed at random moments, and its sender.

Shared by tests/test_kill9.py (kill -9) and tests/lazyfs/driver.py (power
cuts over LazyFS), so both judge a recovered log by the same rule. Options
were a copy in the driver (two rules that drift) or importing test_kill9's
private functions from the driver (a test module as a library); this module
is the third. The rule:

- every batch that got a 204 is present, unless retention may have deleted
  it: then it is stamped before the TTL, and the missing ones are a prefix;
- nothing that was never sent appears;
- the one batch in flight at the kill, whose answer was lost, may be
  present or absent.

The store runs with a retention TTL of TTL_MS and one threshold check that
fires on every host (write_config).
"""

import json
import threading
import time
from pathlib import Path
from typing import Any

from gregoreo.facts.domain import SeriesId
from gregoreo.facts.domain.events import SampleAppended, SeriesDefined
from tests.ingest_process import IngestProcess, series
from tests.stores import disk_events

TTL_MS = 2000
HOSTS = 4
# Fires on every host from batch 1 on (batch n's value is n), and each
# phase brings new hosts, so every run between kills writes new alert
# transitions. With ingest's Refusing notifier they stay pending: the kills
# land among transition audits, DeliveryFailing facts and check-state
# snapshots at rolls, not only among samples. Options were no check (what
# the runs had: none of those records was ever cut) or one that also
# resolves (the values only grow, so a threshold can't, and a second check
# kind adds nothing the cut can see).
CHECK = {"type": "threshold", "name": "loaded", "matcher": {"__name__": "load"}, "threshold": 0.5}


def write_config(directory: Path) -> None:
    """The tenant's config: small segments, TTL_MS retention, and CHECK."""
    (directory / "checks").mkdir(parents=True)
    (directory / "tenant.json").write_text(
        json.dumps({"segment_size": 1024, "retention": f"{TTL_MS}ms"})
    )
    (directory / "checks" / "loaded.json").write_text(json.dumps(CHECK))


def hosts(phase: int) -> set[str]:
    return {f"h{phase}-{h}" for h in range(HOSTS)}


def sent_batches(
    process: IngestProcess, phase: int, first: int, stop: threading.Event, out: dict[str, Any]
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
            batch = [series({"__name__": "load", "host": h}, timestamp, n) for h in hosts(phase)]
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


def recovered(data: Path) -> dict[int, set[tuple[str, int]]]:
    """The batches the log holds: value n -> {(host, timestamp)}."""
    labels: dict[SeriesId, dict[str, str]] = {}
    found: dict[int, set[tuple[str, int]]] = {}
    for recorded in disk_events(data):
        event = recorded.event
        if isinstance(event, SeriesDefined):
            labels[event.series_id] = dict(event.labels.pairs)
        elif isinstance(event, SampleAppended):
            host = labels[event.series_id]["host"]
            found.setdefault(int(event.sample.value), set()).add((host, event.sample.timestamp))
    return found


def check(kill: int, found: dict[int, set[tuple[str, int]]], out: dict[str, Any], now: int) -> None:
    # Nothing never sent: every value in the log is a batch we sent, and
    # whole (a batch is one record, all its samples or none).
    for n, samples in found.items():
        assert n in out["acked"] or n in out["lost"], f"kill {kill}: batch {n} never sent"
        timestamp, phase = out["sent"][n]
        assert samples == {(h, timestamp) for h in hosts(phase)}, (kill, n)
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
