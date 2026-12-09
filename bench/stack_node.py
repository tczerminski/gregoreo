"""gregoreo as its own process, for `python -m bench stack`.

Runs one configuration in real time: every `scrape` seconds of wall time it
appends one scrape of the workload with one `append_batch` (group commit, WAL
on disk) and lets the checks run in the write path. The harness reads this
process's CPU and RSS from outside, as it does VictoriaMetrics' and vmalert's.

The samples are generated here, not sent over HTTP: gregoreo has no ingestion
endpoint yet. Generating them costs CPU in this process, but the same in the
run with checks and in the one without, and the benchmark only ever compares
the two (alerting cost = with checks - without). Absolute numbers of this
process include the generator; the harness says so.

Data time is ticks (scrape number), so the checks' for/resolve durations keep
the meaning they have in the virtual-clock benchmark; vmalert gets the same
durations in seconds (ticks x scrape).
"""

import argparse
import json
import os
import time

from bench.rules import REFERENCE_CHECK, make_rules
from bench.workload import Workload
from gregoreo import open_store
from gregoreo.domain.checks import CheckState


class _Fired:
    def __init__(self) -> None:
        self.fired: list[tuple[int, int, float]] = []  # (series, tick, wall time)

    def notify(self, transition) -> None:
        if transition.check == REFERENCE_CHECK and transition.to_state is CheckState.FIRING:
            series = int(dict(transition.labels.pairs)["series"])
            self.fired.append((series, transition.timestamp, time.time()))


def _sleep_until(deadline: float) -> None:
    remaining = deadline - time.time()
    if remaining > 0:
        time.sleep(remaining)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--n", type=int, required=True)
    p.add_argument("--k", type=int, required=True, help="0: no checks (the baseline)")
    p.add_argument("--duration", type=int, required=True, help="workload ticks")
    p.add_argument("--ticks", type=int, required=True, help="ticks to write (>= duration)")
    p.add_argument("--scrape", type=float, required=True, help="seconds between scrapes")
    p.add_argument("--seed", type=int, required=True)
    p.add_argument("--t0", type=float, required=True, help="wall time of tick 0")
    p.add_argument("--until", type=float, required=True, help="stay alive until this time")
    p.add_argument("--wal", required=True)
    p.add_argument("--out", required=True)
    args = p.parse_args()

    workload = Workload.generate("mixed", args.n, args.duration, args.seed)
    checks = [r.check for r in make_rules(workload, args.k)] if args.k else []
    labels = workload.labels
    notifier = _Fired()
    late: list[float] = []
    with open_store(os.path.join(args.wal, "wal.bin"), checks, notifier) as store:
        for t in range(args.ticks):
            due = args.t0 + t * args.scrape
            _sleep_until(due)
            late.append(time.time() - due)
            values = workload.scrape(t)
            store.append_batch([(labels[i], t, v) for i, v in enumerate(values)])
        # Stay idle until the harness has read the last CPU and RSS numbers:
        # exiting would take the process (and its counters) away.
        _sleep_until(args.until)
    with open(args.out, "w") as f:
        json.dump({"fired": notifier.fired, "late_s": late}, f)


if __name__ == "__main__":
    main()
