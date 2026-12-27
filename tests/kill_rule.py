"""The acknowledgement rule of a store killed at random moments, and its sender.

Shared by tests/test_kill9.py (kill -9) and tests/lazyfs/driver.py (power
cuts over LazyFS), so both judge a recovered log by the same rule. Options
were a copy in the driver (two rules that drift) or importing test_kill9's
private functions from the driver (a test module as a library); this module
is the third. The rule:

- every batch that got a 204 is present, unless retention may have deleted
  it: then it is stamped before the TTL, and the missing ones are a prefix;
- nothing that was never sent appears;
- the one batch in flight at the kill, which got a 503, may be present or
  absent.

The sender writes to a gateway, which is not killed: it says 503 for the batch
whose acknowledgement `ingest` died with, where a sender of `ingest`'s own would
have heard nothing. A 503 before the kill, and no answer at all, are faults.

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
from gregoreo.facts.domain.owed import Owed
from tests.ingest_process import Gateway, IngestProcess, series
from tests.port_client import NO_REPORTS, PortClient
from tests.stores import disk_events

TTL_MS = 2000
# Seconds the sender waits for an answer. Longer than the 10 s the gateway gives `ingest`:
# silence is the gateway's fault. Who waits for the sender waits longer still, so that its
# own error is the one raised.
ANSWER_S = 15
HOSTS = 4
# Fires on every host from batch 1 on (batch n's value is n), and each
# phase brings new hosts, so every run between kills writes new alert
# transitions. Nobody reports a delivery, so they stay owed: the kills
# land among transition audits, and among snapshots of the checks' states and of
# what is owed at rolls, not only among samples. Options were no check (what
# the runs had: none of those records was ever cut) or one that also
# resolves (the values only grow, so a threshold can't, and a second check
# kind adds nothing the cut can see).
CHECK = {"type": "threshold", "name": "loaded", "matcher": {"__name__": "load"}, "threshold": 0.5}


def write_config(directory: Path) -> None:
    """The shard's config: small segments, TTL_MS retention, and CHECK."""
    (directory / "checks").mkdir(parents=True)
    (directory / "shard.json").write_text(
        json.dumps({"segment_size": 1024, "retention": f"{TTL_MS}ms"})
    )
    (directory / "checks" / "loaded.json").write_text(json.dumps(CHECK))


def hosts(phase: int) -> set[str]:
    return {f"h{phase}-{h}" for h in range(HOSTS)}


def sent_batches(
    gateway: Gateway,
    process: IngestProcess,
    phase: int,
    first: int,
    stop: threading.Event,
    out: dict[str, Any],
) -> None:
    """Send batch after batch to `gateway` until stopped or `process` is killed.

    Batch n holds one sample per host of the phase, all with value n and one
    timestamp (wall time, so retention judges them as it would real data;
    each batch's later than the last, as one series' samples must be).
    Anything else (an assertion, a bug here) is raised: run it
    `in_background` and ask its future for the result, since a bare thread's
    exception would only be printed.
    """
    n = first
    while not stop.is_set():
        timestamp = max(int(time.time() * 1000), out["last_timestamp"] + 1)
        out["last_timestamp"] = timestamp
        batch = [series({"__name__": "load", "host": h}, timestamp, n) for h in hosts(phase)]
        out["sent"][n] = (timestamp, phase)
        code = gateway.write(batch, timeout=ANSWER_S)
        if code == 503 and process.killed:  # nobody knows whether it is written
            out["lost"].add(n)
            return
        assert code == 204, f"batch {n}: {code}"
        out["acked"].add(n)
        n += 1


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


def owed_and_well(gateway: Gateway) -> Owed.Summary:
    """What the restarted `ingest` owes, as its port says. It fired, and nobody reports a
    delivery: that is no problem of its own, and `/status` is ok until it has waited for
    60 s. The gateway outlives every `ingest` of a run, so it may have."""
    code, body = gateway.status()
    late = body.pop("owed")["waited_seconds"] >= 60
    assert (code, body) == (
        503 if late else 200,
        {"status": "degraded" if late else "ok", "problems": []},
    )
    with PortClient.connected(gateway.path) as client:
        client.report(NO_REPORTS)
        assert client.owed is not None
        return client.owed
