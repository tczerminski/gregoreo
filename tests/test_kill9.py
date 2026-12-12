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

import random
import threading
import time

import pytest

from tests.kill_rule import check, recovered, sent_batches, write_config
from tests.serve_process import ServeProcess

KILLS = 20
# Killed without waiting for the bind: the first at once after Popen, so before
# serve can bind; the others a random time after it, before or after the bind
# (see the loop).
STARTUP_KILLS = {3, 8, 13, 18}
SEED = 20261212


@pytest.mark.process
def test_kill9_at_random_points_recovers(tmp_path):
    config = tmp_path / "config"
    write_config(config)
    data = tmp_path / "data"
    data.mkdir()
    rng = random.Random(SEED)
    out: dict = {"sent": {}, "acked": set(), "lost": set(), "last_timestamp": 0}
    deleted_any = False
    startup = 0.1  # seconds from Popen to bound, measured at every start that waits
    unbound_kills = 0

    for kill in range(KILLS):
        if kill in STARTUP_KILLS:
            # Mid-import, mid-recovery or just bound. The first at once, with
            # no sleep: the interpreter can't have started, imported and bound
            # yet, so at least one kill lands before the bind and
            # `unbound_kills` below can't flake. It used to sleep up to 20 ms,
            # on the reasoning that a start takes longer; but a sleep is a
            # lower bound only, and the macOS runners in CI overslept it past
            # the bind (all four kills bound, `assert unbound_kills` failed).
            # Options were a longer margin (any number is a guess on a loaded
            # runner), a hook in serve that pauses before binding (test-only
            # code in the product), or no sleep at all (this: the only margin
            # that doesn't depend on the scheduler). The others within the time
            # a start took last (about 0.1 s here), capped at 80 ms so one
            # slow start doesn't push them all past the bind: they are the
            # ones meant to land mid-recovery, and may or may not.
            process = ServeProcess(config, data, wait=False)
            if kill == min(STARTUP_KILLS):
                assert process.url is None, "bound before an immediate kill"
            else:
                time.sleep(rng.uniform(0.0, min(startup, 0.08)))
            unbound_kills += process.url is None
            process.kill9()
        else:
            began = time.monotonic()
            process = ServeProcess(config, data)  # recovery succeeded: it bound
            startup = time.monotonic() - began
            stop = threading.Event()
            sender = threading.Thread(
                target=sent_batches,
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
        found = recovered(data)
        check(kill, found, out, now)
        deleted_any = deleted_any or bool(out["acked"] - found.keys())

    final = ServeProcess(config, data)
    try:
        # 503: the check fired and its alerts are pending, Refusing can't
        # send them. Asked of /status, not of the log: the DeliveryFailing
        # fact is written once, when the outage starts, and the TTL deletes
        # its segment long before the last kill; the state carries on in
        # every snapshot since.
        code, body = final.status()
        assert code == 503
        assert [p["kind"] for p in body["problems"]] == ["delivery_failing"]
    finally:
        exit_code = final.terminate()
    assert exit_code == 0
    # The run proved something only if retention deleted, and if some kill
    # caught a batch in flight.
    assert deleted_any
    assert out["lost"]
    assert unbound_kills
    assert len(out["acked"]) > KILLS
