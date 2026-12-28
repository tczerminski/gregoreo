"""`kill -9` a real `ingest` at seeded random moments; every restart must recover.

docs/adr/0039, "Four test levels", level 3. One sender POSTs batches, one at a time, to
a gateway that lives through every kill, while `ingest` rolls tiny segments
(`segment_size` 1024) and runs retention after each roll (a TTL of 2 s, so segments are
deleted while the test runs). At a random moment `ingest` is killed with SIGKILL, and
started again: recovery must succeed (it binds, and answers the gateway), and the log
must keep the acknowledgement rule:

- every batch that got a 204 is present, unless retention may have deleted
  it: then it is stamped before the TTL, and the missing ones are a prefix;
- nothing that was never sent appears;
- the one batch in flight at the kill, which got a 503, may be present or
  absent.

What a kill cannot test: it drops the process, not the page cache, so data
written but not synced survives it. The power cut is the system-call sweep's
(tests/test_disk_crashes.py) and LazyFS's job. What it does test: the real
`python -m gregoreo ingest`, its loop, its signals, and recovery from
whatever moment the kernel stopped it in, including mid-roll,
mid-retention, and (the kills in STARTUP_KILLS, which land before ingest is
bound) mid-recovery. Each phase sends to series of its own (`h{phase}-{h}`),
so older ones age out and retention drops them.

Segment compaction runs as in production: a child builds each closed
segment's `.col`, `ingest` appends it between frames and commits it
(docs/adr/0040). With 1 KiB segments every few batches roll, so kills land
mid-build, mid-slice, mid-commit and among `.col` files retention deletes;
recovery must accept every one of those states. The kills in COL_KILLS wait
until a `.col` is on disk that the previous kill did not find, so a compaction
committed (or began) in this very run: a condition, not a sleep, since a
child's start takes as long as the machine makes it.
`kills_with_new_col` counts the kills that found such a `.col`; a `.col` left
over from an earlier run proves nothing.

Not tested here: a second ingest started while the first runs. The first
holds the flock until its process ends, however it ends, and a fail-stop is
that end (`os._exit`, nothing drained first); the refusal is test_main.py's
lock tests'.
"""

import os
import random
import threading
import time
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.domain import CheckQuarantined, SampleAppended, SeriesDefined, SeriesId
from gregoreo.facts.domain.checks import SeriesPhase, SeriesPhaseChanged
from gregoreo.facts.domain.checks.phases import Window
from tests.background import in_background
from tests.given_checks import give
from tests.ingest_process import Gateway, IngestProcess
from tests.kill_rule import (
    ANSWER_S,
    CHECK,
    check,
    owed_and_well,
    recovered,
    sent_batches,
    write_config,
)
from tests.proc import until
from tests.stores import disk_events, holds

KILLS = 20
# Killed without waiting for the bind: the first at once after Popen, so before
# ingest can bind; the others a random time after it, before or after the bind
# (see the loop).
STARTUP_KILLS = {3, 8, 13, 18}
# Kills that first wait for a `.col` new since the previous kill, after their
# random sleep.
# Not every kill: the others must still land before the first compaction of
# a start (a child takes a while), which waiting would rule out.
COL_KILLS = {5, 11, 16}
SEED = 20261212
PAUSES = 10  # of the sender, for a new `.col`, at most: one is enough but on a slow machine
WAIT_S = 30.0  # for a `.col` to appear: only ever reached when the test fails


def _cols(data: Path) -> list[str]:
    return [name for name in os.listdir(data / "wal") if name.endswith(".col")]


def decisions_whole(kill: int, data: Path, out: dict[str, Any]) -> None:
    """Every sample with its decisions, and no check quarantined (docs/adr/0049).

    The check fires on every host at its first sample above its threshold
    (batch n's value is n, so values only grow), so a host whose firing
    sample the log still holds has, right after it in its record, the phase change OK -> FIRING with
    the window (its timestamp, 1), and no host has one anywhere else. A
    record cut by the kill is whole or gone, so the rule holds after every
    kill; and the record replays as it was written, so no start quarantined
    the check (a DecisionMismatch would be a fact in the log)."""
    first: dict[int, int] = {}  # phase -> the value of its first batch above the threshold
    for n, (_, phase) in sorted(out["sent"].items()):
        if n > CHECK["threshold"]:
            first.setdefault(phase, n)
    events = disk_events(data)
    hosts: dict[SeriesId, str] = {}
    expected: list[tuple[int, SeriesId, int]] = []
    found: list[tuple[int | None, SeriesId, int]] = []
    for i, recorded in enumerate(events):
        event = recorded.event
        assert not isinstance(event, CheckQuarantined), f"kill {kill}: {event}"
        if isinstance(event, SeriesDefined):
            hosts[event.series_id] = dict(event.labels.pairs)["host"]
        elif isinstance(event, SampleAppended):
            phase = int(hosts[event.series_id].split("-")[0][1:])
            if int(event.sample.value) == first.get(phase):
                expected.append((recorded.lsn, event.series_id, event.sample.timestamp))
        elif isinstance(event, SeriesPhaseChanged):
            sample = events[i - 1] if events[i - 1].lsn == recorded.cause else None
            assert sample is not None, f"kill {kill}: a decision away from its sample"
            assert holds(sample, SampleAppended), f"kill {kill}: a decision caused by no sample"
            assert (event.from_phase, event.to_phase) == (SeriesPhase.OK, SeriesPhase.FIRING)
            assert event.window == Window(sample.event.sample.timestamp, 1)
            found.append((recorded.cause, event.series_id, event.window.since))
    assert found == expected, f"kill {kill}: samples without their decisions"
    out["decided"] = out.get("decided", 0) + len(found)


def _to_compact(data: Path) -> bool:
    """Whether a segment waits for its `.col`: the active one and the newest closed one do not."""
    return sum(name.endswith(".seg") for name in os.listdir(data / "wal")) > 2


def _a_new_col(data: Path, process: IngestProcess, before: set[str]) -> bool:
    """Waits for a `.col` not in `before`; False once none can come, as nobody sends."""
    deadline = time.monotonic() + WAIT_S
    while not set(_cols(data)) - before:
        if not _to_compact(data):
            # Looked at again: the last one may have become a `.col` between the two looks.
            return bool(set(_cols(data)) - before)
        assert time.monotonic() < deadline, f"no .col in {WAIT_S} s: {''.join(process.lines)}"
        time.sleep(0.01)
    return True


@pytest.mark.process
def test_kill9_at_random_points_recovers(tmp_path: Path, gateway: Gateway) -> None:
    config = tmp_path / "config"
    write_config(config)
    data = tmp_path / "data"
    data.mkdir()
    give(config, data, CHECK)
    rng = random.Random(SEED)
    out: dict[str, Any] = {"sent": {}, "acked": set(), "lost": set(), "last_timestamp": 0}
    deleted_any = False
    startup = 0.1  # seconds from Popen to bound, measured at every start that waits
    unbound_kills = 0
    kills_with_new_col = 0
    cols_before: set[str] = set()  # the `.col` files the previous kill left

    for kill in range(KILLS):
        if kill in STARTUP_KILLS:
            # Mid-import, mid-recovery or just bound. The first at once, with
            # no sleep: the interpreter can't have started, imported and bound
            # yet, so at least one kill lands before the bind and
            # `unbound_kills` below can't flake. It used to sleep up to 20 ms,
            # on the reasoning that a start takes longer; but a sleep is a
            # lower bound only, and the macOS runners CI had before ADR 0052
            # overslept it past the bind (all four kills bound, `assert
            # unbound_kills` failed).
            # Options were a longer margin (any number is a guess on a loaded
            # runner), a hook in ingest that pauses before binding (test-only
            # code in the product), or no sleep at all (this: the only margin
            # that doesn't depend on the scheduler). The others within the time
            # a start took last (about 0.1 s here), capped at 80 ms so one
            # slow start doesn't push them all past the bind: they are the
            # ones meant to land mid-recovery, and may or may not.
            process = IngestProcess(config, data, gateway.path, wait=False)
            if kill == min(STARTUP_KILLS):
                assert process.address is None, "bound before an immediate kill"
            else:
                time.sleep(rng.uniform(0.0, min(startup, 0.08)))
            unbound_kills += process.address is None
            process.kill9()
        else:
            began = time.monotonic()
            process = IngestProcess(config, data, gateway.path)  # recovery succeeded: it bound
            startup = time.monotonic() - began
            stop = threading.Event()
            first = len(out["sent"])
            sending = in_background(sent_batches, gateway, process, kill, first, stop, out)
            try:
                time.sleep(rng.uniform(0.05, 0.6))
                if kill in COL_KILLS:
                    # The sender pauses for the wait: retention runs with a
                    # write, so the oldest segment stays until its `.col` is
                    # made. Against a sender at full speed on a loaded machine
                    # a child may start slower than segments fill: the oldest
                    # one, always the next to compact, is then always at its
                    # TTL and gone before its child opens it (56 builds in a
                    # row, in 30 s, on 6 CPUs under 12 busy loops).
                    # The last batch before the pause may still delete the
                    # one whose child is starting, and leave none to compact:
                    # then it sends until there is one, and pauses again.
                    for _ in range(PAUSES):
                        stop.set()
                        sending.result(ANSWER_S + 5)
                        made = _a_new_col(data, process, cols_before)
                        stop.clear()
                        first = len(out["sent"])
                        sending = in_background(
                            sent_batches, gateway, process, kill, first, stop, out
                        )
                        if made:
                            break
                        until(lambda: sending.done() or _to_compact(data), "one to compact")  # noqa: B023 (called at once)
                    else:
                        raise AssertionError(f"no .col in {PAUSES} pauses of the sender")
                process.kill9()
            finally:
                stop.set()
            sending.result(ANSWER_S + 5)  # raises what the sender raised

        cols = set(_cols(data))
        kills_with_new_col += bool(cols - cols_before)
        cols_before = cols
        now = int(time.time() * 1000)
        found = recovered(data)
        check(kill, found, out, now)
        decisions_whole(kill, data, out)
        deleted_any = deleted_any or bool(out["acked"] - found.keys())

    final = IngestProcess(config, data, gateway.path)
    try:
        # The check fired, and nobody reports a delivery: its alert is owed. The TTL
        # deleted the segment it fired in long before the last kill, so only the
        # snapshots, one at each roll since, say so.
        owed = owed_and_well(gateway)
        oldest_segment = min(int(path.name[:20]) for path in (data / "wal").iterdir())
        assert owed.count > 0
        assert owed.oldest < oldest_segment
    finally:
        exit_code = final.terminate()
    assert exit_code == 0
    # The run proved something only if retention deleted, and if some kill
    # caught a batch in flight.
    assert deleted_any
    assert out["lost"]
    assert unbound_kills
    assert len(out["acked"]) > KILLS
    # Compaction ran under the kills: some found a `.col` made since the
    # kill before (at least the COL_KILLS, unless retention took every new
    # one in the instant between the wait and the kill), and recovery read
    # it (`recovered` reads the log through each `.col`).
    assert kills_with_new_col
    # Records with decisions were among those the kills cut and recovery read.
    assert out["decided"]
